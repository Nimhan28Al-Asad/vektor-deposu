package dugum

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"vektordeposu/vektor"
)

// Test için sahte DiskDepo açıcı (Üye 3'ün AcDiskDepo'su hazır olana kadar)
func testDepoAc(t *testing.T) *DiskDepo {
	t.Helper()
	klasor := t.TempDir()

	metinDosya, err := os.OpenFile(filepath.Join(klasor, "metin.dat"), os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("metin.dat açılamadı: %v", err)
	}
	vektorDosya, err := os.OpenFile(filepath.Join(klasor, "vektor.dat"), os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		metinDosya.Close()
		t.Fatalf("vektor.dat açılamadı: %v", err)
	}

	return &DiskDepo{
		klasor:      klasor,
		metinDosya:  metinDosya,
		vektorDosya: vektorDosya,
		ofsetler:    make(map[uint64]int64),
	}
}

func testVektor(ilk float32) []byte {
	v := make([]float32, vektor.Boyut)
	v[0] = ilk
	return vektor.Kodla(v)
}

func TestKaydetGetirVeIdempotent(t *testing.T) {
	d := testDepoAc(t)
	defer d.Kapat()

	if err := d.Kaydet(1, "ilk kayit", testVektor(1.0)); err != nil {
		t.Fatalf("Kaydet(1) hatası: %v", err)
	}
	// Aynı ID tekrar geldiğinde diske yazmadan nil dönmeli (idempotent)
	if err := d.Kaydet(1, "farkli metin", testVektor(0.5)); err != nil {
		t.Fatalf("ikinci Kaydet(1) hatası: %v", err)
	}

	if d.Sayi() != 1 {
		t.Fatalf("beklenen kayıt sayısı 1, gelen %d", d.Sayi())
	}

	metin, ok, err := d.Getir(1)
	if err != nil || !ok || metin != "ilk kayit" {
		t.Fatalf("Getir(1) beklenen=('ilk kayit', true, nil), gelen=(%q, %v, %v)", metin, ok, err)
	}

	_, ok, err = d.Getir(99)
	if err != nil || ok {
		t.Fatalf("olmayan kayıt için false bekleniyordu, gelen=(%v, %v)", ok, err)
	}

	// Dosya boyutlarını kontrol et: 1 adet 1544 baytlık vektör kaydı olmalı
	info, err := os.Stat(filepath.Join(d.klasor, "vektor.dat"))
	if err != nil {
		t.Fatalf("stat hatası: %v", err)
	}
	if info.Size() != vektorKayitBoyut {
		t.Fatalf("vektor.dat boyutu %d olmalı, gelen %d", vektorKayitBoyut, info.Size())
	}
}

func TestAraDogruluk(t *testing.T) {
	d := testDepoAc(t)
	defer d.Kapat()

	_ = d.Kaydet(10, "dusuk", testVektor(0.2))
	_ = d.Kaydet(20, "en yuksek", testVektor(1.0))
	_ = d.Kaydet(30, "orta", testVektor(0.6))

	sorgu := make([]float32, vektor.Boyut)
	sorgu[0] = 1.0

	sonuclar, err := d.Ara(sorgu, 2)
	if err != nil {
		t.Fatalf("Ara hatası: %v", err)
	}
	if len(sonuclar) != 2 {
		t.Fatalf("2 sonuç bekleniyordu, gelen %d", len(sonuclar))
	}
	if sonuclar[0].ID != 20 || sonuclar[0].Metin != "en yuksek" {
		t.Fatalf("ilk sonuç ID=20 bekleniyordu, gelen=%+v", sonuclar[0])
	}
	if sonuclar[1].ID != 30 || sonuclar[1].Metin != "orta" {
		t.Fatalf("ikinci sonuç ID=30 bekleniyordu, gelen=%+v", sonuclar[1])
	}
}

func TestEszamanliAraVeKaydet(t *testing.T) {
	d := testDepoAc(t)
	defer d.Kapat()

	sorgu := make([]float32, vektor.Boyut)
	sorgu[0] = 1.0

	var wg sync.WaitGroup
	// Eşzamanlı yazıcı
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(1); i <= 50; i++ {
			if err := d.Kaydet(i, "kayit", testVektor(float32(i)/50.0)); err != nil {
				t.Errorf("eşzamanlı Kaydet(%d) hatası: %v", i, err)
			}
		}
	}()

	// Eşzamanlı okuyucu / arayıcı
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			if _, err := d.Ara(sorgu, 5); err != nil {
				t.Errorf("eşzamanlı Ara hatası: %v", err)
			}
			_ = d.Sayi()
		}
	}()

	wg.Wait()
	if d.Sayi() != 50 {
		t.Fatalf("50 kayıt bekleniyordu, gelen %d", d.Sayi())
	}
}