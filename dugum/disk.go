package dugum

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"sync"

	"golang.org/x/sys/unix"

	"vektordeposu/vektor"
)

const (
	metinBaslikBoyut  = 16             // id(8) + uzunluk(4) + crc32(4)
	vektorKayitBoyut  = 8 + vektor.Bayt // id(8) + 1536 = 1544 bayt
)

type DiskDepo struct {
	klasor      string
	mu          sync.RWMutex     // Ara (okuma) ve Kaydet (yazma) eşzamanlılık kilidi
	metinDosya  *os.File         // metin.dat dosya tanıtıcısı
	vektorDosya *os.File         // vektor.dat dosya tanıtıcısı
	ofsetler    map[uint64]int64 // id -> metin.dat içindeki başlangıç bayt konumu
	mmapVeri    []byte           // vektor.dat dosyasının mmap ile RAM'e eşlenmiş dilimi
	vektorBoyut int64            // vektor.dat dosyasının güncel geçerli bayt boyutu
}

// AcDiskDepo, klasördeki dosyaları açmakta (yoksa oluşturmakta), kurtarma
// adımlarını uygulamakta ve depoyu kullanıma hazırlamaktadır.
func AcDiskDepo(klasor string) (*DiskDepo, error) {
	// TODO: Üye 3 (açılış, CRC doğrulama, ftruncate, ofsetler ve mmapVeri doldurma)
	return nil, ErrYapilmadi
}

// Kaydet, önce metin.dat'a yazıp fsync, ardından vektor.dat'a yazıp fsync yapar.
// Aynı id ikinci kez gelirse diske yazmadan nil döner (idempotent).
func (d *DiskDepo) Kaydet(id uint64, metin string, v []byte) error {
	if len(v) != vektor.Bayt {
		return vektor.ErrBoyut
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	if _, varMi := d.ofsetler[id]; varMi {
		return nil
	}

	metinBayt := []byte(metin)
	crc := crc32.ChecksumIEEE(metinBayt)

	// 1. metin.dat sonuna ekle -> fsync
	ofset, err := d.metinDosya.Seek(0, 2) // io.SeekEnd = 2
	if err != nil {
		return fmt.Errorf("metin.dat seek hatası: %w", err)
	}

	metinKayit := make([]byte, metinBaslikBoyut+len(metinBayt))
	binary.LittleEndian.PutUint64(metinKayit[0:8], id)
	binary.LittleEndian.PutUint32(metinKayit[8:12], uint32(len(metinBayt)))
	binary.LittleEndian.PutUint32(metinKayit[12:16], crc)
	copy(metinKayit[16:], metinBayt)

	if _, err := d.metinDosya.Write(metinKayit); err != nil {
		return fmt.Errorf("metin.dat write hatası: %w", err)
	}
	if err := d.metinDosya.Sync(); err != nil {
		return fmt.Errorf("metin.dat fsync hatası: %w", err)
	}

	// 2. vektor.dat sonuna ekle -> fsync
	if _, err := d.vektorDosya.Seek(0, 2); err != nil {
		return fmt.Errorf("vektor.dat seek hatası: %w", err)
	}

	vektorKayit := make([]byte, vektorKayitBoyut)
	binary.LittleEndian.PutUint64(vektorKayit[0:8], id)
	copy(vektorKayit[8:], v)

	if _, err := d.vektorDosya.Write(vektorKayit); err != nil {
		return fmt.Errorf("vektor.dat write hatası: %w", err)
	}
	if err := d.vektorDosya.Sync(); err != nil {
		return fmt.Errorf("vektor.dat fsync hatası: %w", err)
	}

	// 3. Bellek içi durumu güncelle ve mmap eşlemesini genişlet
	d.ofsetler[id] = ofset
	d.vektorBoyut += vektorKayitBoyut

	if err := d.mmapGuncelle(); err != nil {
		return fmt.Errorf("mmap güncelleme hatası: %w", err)
	}

	return nil
}

// mmapGuncelle, vektor.dat büyüdüğünde eski eşlemeyi kaldırıp yenisini kurar.
// Bu fonksiyon d.mu.Lock() alınmışken çağrılmalıdır.
func (d *DiskDepo) mmapGuncelle() error {
	if len(d.mmapVeri) > 0 {
		if err := unix.Munmap(d.mmapVeri); err != nil {
			return err
		}
		d.mmapVeri = nil
	}
	if d.vektorBoyut == 0 {
		return nil
	}
	veri, err := unix.Mmap(int(d.vektorDosya.Fd()), 0, int(d.vektorBoyut), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return err
	}
	d.mmapVeri = veri
	return nil
}

// Getir, id'ye ait metni ofset haritasından pread (ReadAt) ile okur.
func (d *DiskDepo) Getir(id uint64) (string, bool, error) {
	d.mu.RLock()
	ofset, varMi := d.ofsetler[id]
	dosya := d.metinDosya
	d.mu.RUnlock()

	if !varMi {
		return "", false, nil
	}

	return d.metinOku(dosya, ofset)
}

func (d *DiskDepo) metinOku(dosya *os.File, ofset int64) (string, bool, error) {
	baslik := make([]byte, metinBaslikBoyut)
	if _, err := dosya.ReadAt(baslik, ofset); err != nil {
		return "", false, fmt.Errorf("metin başlık okuma hatası: %w", err)
	}
	uzunluk := binary.LittleEndian.Uint32(baslik[8:12])
	metinBayt := make([]byte, uzunluk)
	if _, err := dosya.ReadAt(metinBayt, ofset+metinBaslikBoyut); err != nil {
		return "", false, fmt.Errorf("metin gövde okuma hatası: %w", err)
	}
	return string(metinBayt), true, nil
}

// Ara, mmap edilmiş vektor.dat üzerinde brute-force iç çarpım yapar.
func (d *DiskDepo) Ara(sorgu []float32, k int) ([]vektor.Sonuc, error) {
	if k <= 0 {
		return nil, nil
	}

	d.mu.RLock()
	defer d.mu.RUnlock()

	if len(d.mmapVeri) == 0 || d.vektorBoyut < vektorKayitBoyut {
		return nil, nil
	}

	kayitSayisi := int(d.vektorBoyut / vektorKayitBoyut)
	adaylar := make([]vektor.Sonuc, 0, kayitSayisi)
	geciciVec := make([]float32, vektor.Boyut)

	for i := 0; i < kayitSayisi; i++ {
		bas := i * vektorKayitBoyut
		id := binary.LittleEndian.Uint64(d.mmapVeri[bas : bas+8])
		vBayt := d.mmapVeri[bas+8 : bas+vektorKayitBoyut]

		for j := 0; j < vektor.Boyut; j++ {
			geciciVec[j] = math.Float32frombits(binary.LittleEndian.Uint32(vBayt[j*4 : j*4+4]))
		}
		skor := vektor.IcCarpim(sorgu, geciciVec)
		adaylar = append(adaylar, vektor.Sonuc{ID: id, Skor: skor})
	}

	enIyiler := vektor.EnIyiK(adaylar, k)

	// Yalnızca ilk k sonucun metnini diskten okuyup doldur
	for i := range enIyiler {
		if ofset, varMi := d.ofsetler[enIyiler[i].ID]; varMi {
			if m, ok, err := d.metinOku(d.metinDosya, ofset); err == nil && ok {
				enIyiler[i].Metin = m
			}
		}
	}

	return enIyiler, nil
}

func (d *DiskDepo) Sayi() int {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return len(d.ofsetler)
}

func (d *DiskDepo) Kapat() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	var ilkHata error
	if len(d.mmapVeri) > 0 {
		if err := unix.Munmap(d.mmapVeri); err != nil && ilkHata == nil {
			ilkHata = err
		}
		d.mmapVeri = nil
	}
	if d.metinDosya != nil {
		if err := d.metinDosya.Close(); err != nil && ilkHata == nil {
			ilkHata = err
		}
		d.metinDosya = nil
	}
	if d.vektorDosya != nil {
		if err := d.vektorDosya.Close(); err != nil && ilkHata == nil {
			ilkHata = err
		}
		d.vektorDosya = nil
	}
	return ilkHata
}