package koordinator

import (
	"context" // Context
	"encoding/binary"
	"errors" // New
	"time"

	"vektordeposu/kumepb"
	"vektordeposu/vektor" // Sonuc

	"hash/fnv" // FNV-1a

	"sync"
	//add sync", "time", "vektordeposu/kumepb".
)

// Yerlesim, kayıtların hangi düğümlerde saklanacağına karar veren ve kayıtları
// o düğümlerden geri toplayan katmandır. İstemci sunucusu (sunucu.go) yalnızca
// bu arayüzü kullanmaktadır; kume.conf'taki YERLESIM değeriyle seçilmektedir:
//
//	YERLESIM=basit   BasitYerlesim (basit_yerlesim.go): hazır, geçici
//	YERLESIM=shard   ShardYerlesim (aşağıda): ★ sizin yazacağınız
type Yerlesim interface {
	// Ekle, kaydı R düğüme yazmaktadır. nil döndüyse kayıt R düğümde fsync ile
	// yazılmış ve katalog da diske fsync ile yazılmıştır ("OK bir sözdür").
	// Hatalar: ErrVar, ErrYetersizKopya.
	Ekle(ctx context.Context, id uint64, metin string, v []byte) error

	// Getir, kaydın metnini kopyaların bulunduğu düğümlerden okumaktadır.
	// Hatalar: ErrBulunamadi (katalogda yok), ErrErisilemez (bütün kopyalar ölü).
	Getir(ctx context.Context, id uint64) (string, error)

	// Sor, soru vektörüne en yakın k kaydı bulmaktadır. cevapVeren/sorgulanan,
	// istemciye "RESULTS n 4/5" biçiminde bildirilmektedir.
	Sor(ctx context.Context, v []byte, k int) (sonuclar []vektor.Sonuc, cevapVeren, sorgulanan int, err error)

	// Toplam, katalogdaki kayıt sayısıdır (STATS çıktısının TOPLAM satırı).
	Toplam() int
}

var (
	ErrVar           = errors.New("VAR")
	ErrYetersizKopya = errors.New("YETERSIZ_KOPYA")
	ErrBulunamadi    = errors.New("NOT_FOUND")
	ErrErisilemez    = errors.New("ERISILEMEZ")
	ErrYapilmadi     = errors.New("henüz yazılmadı")
)

// ★★★ BURADAN SONRASI SİZİN YAZACAĞINIZ KISIMDIR (Görev B: shard koordinasyonu) ★★★
//
// ShardYerlesim, kayıtları shard'lara bölmekte ve her shard'ı R düğümde
// saklamaktadır. Ayrıntılar ödev dokümanının "Görev B" bölümündedir. Özet:
//
//   - Shard haritası: hangi shard hangi düğümlerde? Shard sayısını, id → shard
//     eşlemesini ve yeni katılan düğümlerin nasıl kullanılacağını kurgulayınız.
//     Yük dengesi ölçütü: 10.000 ADD sonrasında her düğümdeki kayıt sayısı
//     ortalamanın ±%20'si içinde olmalıdır.

//   - Ekle: id katalogda varsa ErrVar. Aynı id için eşzamanlı iki Ekle'den yalnızca
//     biri başarılı olmalıdır. R düğüme Kaydet isteklerini PARALEL gönderiniz
//     (zaman aşımı 3 sn); başarısız olanların yerine başka canlı düğüm deneyiniz.
//     R onay toplanamazsa ErrYetersizKopya. R onay geldiyse katalog.log'a ekleyiniz
//     → fsync → nil.

//   - Katalog: katalog.log yalnızca sona ekleme ile yazılmaktadır, biçimi sizin
//     tasarımınızdır. Koordinatör kill -9 ile öldürülüp yeniden başlatıldığında
//     katalog diskten yüklenmelidir. Katalogda olmayan bir id, bir düğümde bulunsa
//     bile hiçbir cevapta görünmemelidir.

//   - Getir: kopyaları sırayla deneyiniz (canlılar önce, her biri 1 sn zaman aşımı).
//     Hiçbiri cevap vermezse ErrErisilemez.

//   - Sor: bütün canlı düğümlere PARALEL sorunuz (zaman aşımı 2 sn), sonuçları
//     birleştiriniz, aynı id'yi bir kez sayınız, katalogda olmayanları atınız,
//     en iyi k taneyi döndürünüz (vektor.EnIyiK hazırdır).
//
// Düğümlerin listesi ve onlara gRPC istemcisi kume.go'dadır:
// kume.CanliUyeler(), kume.Uye(id), kume.Istemci(id).

const shardSayisi = 840 // En Küçük Ortak Kat(EKok)(3..8)

func shardNO(id uint64) int {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], id)
	h := fnv.New64a()
	h.Write(buf[:])

	s := int(h.Sum64() % shardSayisi)
	return s
}

func (y *ShardYerlesim) hedefDugumler(id uint64, canlilar []Uye) ([]uint32, error) {

	if y.kopya <= 0 || len(canlilar) < y.kopya {
		return nil, ErrYetersizKopya
	}
	s := shardNO(id)
	hedef := make([]uint32, 0, y.kopya)
	for r := 0; r < y.kopya; r++ {

		hedef = append(hedef, canlilar[(s+r)%len(canlilar)].ID)
	}
	return hedef, nil
}

type ShardYerlesim struct {
	kume  *Kume
	kopya int    // R
	veri  string // katalog.log'un klasörü
	// TODO: katalog, shard haritası, kilitler...
	mu      sync.Mutex
	katalog map[uint64][]uint32
	islemde map[uint64]bool
}

// YeniShardYerlesim, katalogu diskten yükleyip yerleşimi hazırlamaktadır.
func YeniShardYerlesim(kume *Kume, kopya int, veri string) (*ShardYerlesim, error) {
	// TODO

	return &ShardYerlesim{kume: kume, kopya: kopya, veri: veri, katalog: map[uint64][]uint32{}, islemde: map[uint64]bool{}}, nil
}

func (y *ShardYerlesim) Ekle(ctx context.Context, id uint64, metin string, v []byte) error {
	// TODO DONE
	y.mu.Lock()
	_, varMi := y.katalog[id]
	if varMi || y.islemde[id] {
		//y.mu.Unlock() right before return ErrVar
		// (otherwise duplicate/concurrent ADDs violate §6.2).
		y.mu.Unlock()
		return ErrVar
	}
	y.islemde[id] = true
	y.mu.Unlock()

	// Ertelenmiş temizlik işlemi: ID'yi kilit altında islemde map'inden siler.
	defer func() {
		y.mu.Lock()
		delete(y.islemde, id)
		y.mu.Unlock()
	}()

	canlilar := y.kume.CanliUyeler()
	hedefler, err := y.hedefDugumler(id, canlilar)
	if err != nil {
		return err
	}

	denenen := map[uint32]bool{}
	for _, d := range hedefler {
		denenen[d] = true
	}

	onaylanan := y.paralelKaydet(ctx, hedefler, id, metin, v)

	for len(onaylanan) < y.kopya {
		eksik := y.kopya - len(onaylanan)
		var yedek []uint32
		for _, u := range y.kume.CanliUyeler() {
			if denenen[u.ID] {
				continue
			}
			denenen[u.ID] = true
			yedek = append(yedek, u.ID)

			if len(yedek) == eksik {
				break
			}
		}

		if len(yedek) == 0 {
			return ErrYetersizKopya
		}
		onaylanan = append(onaylanan, y.paralelKaydet(ctx, yedek, id, metin, v)...)
	}

	y.mu.Lock()
	y.katalog[id] = onaylanan[:y.kopya]
	y.mu.Unlock()
	return nil
}

func (y *ShardYerlesim) Getir(ctx context.Context, id uint64) (string, error) {
	//todo done
	y.mu.Lock()
	kopyalar, ok := y.katalog[id]
	if !ok {
		y.mu.Unlock()
		return "", ErrBulunamadi
	}
	y.mu.Unlock()

	//task2 put live replicas 1rst
	var canli, olu []uint32

	for _, dugumID := range kopyalar {
		u, ok := y.kume.Uye(dugumID)
		if ok && u.Canli {
			canli = append(canli, dugumID)
		} else {
			olu = append(olu, dugumID)
		}
	}
	sirali := append(canli, olu...)

	//task3
	for _, dugumID := range sirali {
		c, err := y.kume.Istemci(dugumID)
		if err != nil {
			continue
		}

		rctx, iptal := context.WithTimeout(ctx, time.Second)
		g, err := c.Getir(rctx, &kumepb.GetirIstek{Id: id})
		iptal()
		if err == nil && g.Bulundu {
			return g.Metin, nil
		}
	}

	return "", ErrErisilemez
}

func (y *ShardYerlesim) Sor(ctx context.Context, v []byte, k int) ([]vektor.Sonuc, int, int, error) {
	// TODO
	canlilar := y.kume.CanliUyeler()
	if len(canlilar) == 0 {
		return nil, 0, 0, nil
	}
	//scatter in paralel
	type araSonuc struct {
		sonuclar []*kumepb.Sonuc
		err      error
	}
	ch := make(chan araSonuc, len(canlilar))
	for _, u := range canlilar {
		go func(dugumID uint32) {
			rctx, iptal := context.WithTimeout(ctx, 2*time.Second)
			defer iptal()
			c, err := y.kume.Istemci(dugumID)
			if err != nil {
				ch <- araSonuc{err: err}
				return
			}
			a, err := c.Ara(rctx, &kumepb.AraIstek{Vektor: v, K: uint32(k)})
			if err != nil {
				ch <- araSonuc{err: err}
				return
			}
			ch <- araSonuc{sonuclar: a.Sonuclar}
		}(u.ID)
	}

	var hepsi []vektor.Sonuc
	gorulan := map[uint64]bool{}
	cevapVeren := 0
	for range canlilar {
		r := <-ch
		if r.err != nil {
			continue
		} else {
			cevapVeren++
		}
		y.mu.Lock()
		for _, s := range r.sonuclar {
			if _, ok := y.katalog[s.Id]; ok && !gorulan[s.Id] {
				gorulan[s.Id] = true
				hepsi = append(hepsi, vektor.Sonuc{ID: s.Id, Skor: s.Skor, Metin: s.Metin})
			}
		}
		y.mu.Unlock()
	}
	return vektor.EnIyiK(hepsi, k), cevapVeren, len(canlilar), nil
}

func (y *ShardYerlesim) Toplam() int {
	// TODO
	y.mu.Lock()
	defer y.mu.Unlock()
	return len(y.katalog)
}

func (y *ShardYerlesim) paralelKaydet(ctx context.Context, dugumler []uint32, id uint64, metin string, v []byte) []uint32 {

	type kaydetSonuc struct {
		dugumID uint32
		err     error
	}

	ch := make(chan kaydetSonuc, len(dugumler))

	for _, dugumID := range dugumler {
		go func(d uint32) {
			rctx, iptal := context.WithTimeout(ctx, 3*time.Second)
			defer iptal()
			c, err := y.kume.Istemci(d)
			if err == nil {
				_, err = c.Kaydet(rctx, &kumepb.KaydetIstek{Id: id, Metin: metin, Vektor: v})
			}
			ch <- kaydetSonuc{dugumID: d, err: err}
		}(dugumID)
	}

	var onaylanan []uint32

	for range dugumler {
		s := <-ch
		if s.err == nil {
			onaylanan = append(onaylanan, s.dugumID)

		}
	}

	return onaylanan
}
