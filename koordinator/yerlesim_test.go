package koordinator

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
	"vektordeposu/dugum"
	"vektordeposu/kumepb"
	"vektordeposu/vektor"

	"google.golang.org/grpc"
)

// T1 -> R=2, 5 düğüm, 10.000 ADD
func TestHedefDugumler(t *testing.T) {
	// y, canlilar, sayac, id
	y := &ShardYerlesim{kopya: 2} //receiver
	canlilar := []Uye{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}
	sayac := map[uint32]int{}
	// hedef, err := y.hedefDugumler(5, canlilar)

	for id := uint64(1); id <= 10000; id++ {
		hedef, err := y.hedefDugumler(id, canlilar)
		if err != nil || len(hedef) != 2 || hedef[0] == hedef[1] {
			// burada Fatalf ilk hatayı print edip durduruyor programı
			t.Fatalf("hedefDugumler hatalı:%v", hedef)
		}
		for _, d := range hedef {
			sayac[d]++
		}

	}

	for _, u := range canlilar {
		// t.Logf("dugum %d", sayac[u.ID])
		t.Logf("dugum-%d: %d", u.ID, sayac[u.ID])

		//±20% check
		if sayac[u.ID] < 3200 || sayac[u.ID] > 4800 {
			t.Errorf("dugum-%d dengesiz:%d", u.ID, sayac[u.ID])
		}
	}

	_, err := y.hedefDugumler(1, []Uye{{ID: 1}})
	if !errors.Is(err, ErrYetersizKopya) {
		t.Errorf("beklenen ErrYetersizKopya, alınan hata: %v", err)
	}
}

func TestEkle(t *testing.T) {
	// ln, _ := net.Listen("tcp", "127.0.0.1:0")
	// srv := grpc.NewServer()
	// depo := dugum.YeniBellekDepo()
	// kumepb.RegisterDugumServer(srv, &dugum.Sunucu{Depo: depo})
	// go srv.Serve(ln)
	// t.Cleanup(srv.Stop)
	// kume.UyeOl(context.Background(), &kumepb.UyeOlIstek{DugumId: id, Adres: ln.Addr().String()})

	kume, err := YeniKume(t.TempDir())
	if err != nil {
		(t.Fatal(err))
	}
	sunucular := map[uint32]*grpc.Server{}
	depolar := map[uint32]*dugum.BellekDepo{}
	// _ = sunucular

	for id := uint32(1); id <= 3; id++ {
		sunucular[id], depolar[id] = testDugumAc(t, kume, id)
	}
	y, err := YeniShardYerlesim(kume, 2, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	v := make([]byte, vektor.Bayt)
	if err := y.Ekle(context.Background(), 1, "merhaba", v); err != nil {
		t.Fatal(err)
	}

	if y.Toplam() != 1 {
		t.Fatalf("beklenen Toplam=1, alınan=%d", y.Toplam())
	}
	toplamKopya := 0
	for _, d := range depolar {
		toplamKopya += d.Sayi()
	}
	if toplamKopya != 2 {
		t.Fatalf("beklenen 2 kopya, alınan=%d", toplamKopya)
	}
	ch := make(chan error, 2)
	for range 2 {
		go func() { ch <- y.Ekle(context.Background(), 2, "es", v) }()
	}
	okSayisi, varSayisi := 0, 0
	for range 2 {
		err := <-ch
		if err == nil {
			okSayisi++
		} else if errors.Is(err, ErrVar) {
			varSayisi++
		}
	}
	if okSayisi != 1 || varSayisi != 1 || y.Toplam() != 2 {
		t.Fatalf("beklenen 1 OK + 1 ErrVar + Toplam=2, alınan: ok=%d var=%d toplam=%d", okSayisi, varSayisi, y.Toplam())
	}

	//killed-replica backup fallback + < R ErrYetersizKopya
	hedefler, err := y.hedefDugumler(3, kume.CanliUyeler())
	if err != nil {
		t.Fatal(err)
	}
	sunucular[hedefler[0]].Stop()
	if err := y.Ekle(context.Background(), 3, "yedek", v); err != nil || y.Toplam() != 3 {
		t.Fatalf("yedek ekle başarısız: err=%v toplam=%d", err, y.Toplam())
	}
	sunucular[hedefler[1]].Stop()
	if err := y.Ekle(context.Background(), 4, "yok", v); !errors.Is(err, ErrYetersizKopya) || y.Toplam() != 3 {
		t.Fatalf("beklenen ErrYetersizKopya + Toplam=3, alınan: err=%v toplam=%d", err, y.Toplam())
	}

}

func testDugumAc(t *testing.T, kume *Kume, id uint32) (*grpc.Server, *dugum.BellekDepo) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	srv := grpc.NewServer()
	depo := dugum.YeniBellekDepo()
	kumepb.RegisterDugumServer(srv, &dugum.Sunucu{Depo: depo})
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	if _, err := kume.UyeOl(
		context.Background(),
		&kumepb.UyeOlIstek{DugumId: id,
			Adres: ln.Addr().String()}); err != nil {
		t.Fatal(err)
	}

	return srv, depo
}

type yavasDugum struct {
	kumepb.UnimplementedDugumServer
	gecikme time.Duration
}

func (y *yavasDugum) Kaydet(ctx context.Context, r *kumepb.KaydetIstek) (*kumepb.KaydetCevap, error) {
	select {
	case <-time.After(y.gecikme):
		return &kumepb.KaydetCevap{}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestEkleZamanAsimi(t *testing.T) {
	kume, err := YeniKume(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}

	y, err := YeniShardYerlesim(kume, 2, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, depo1 := testDugumAc(t, kume, 1)
	_, depo2 := testDugumAc(t, kume, 2)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	kumepb.RegisterDugumServer(srv, &yavasDugum{gecikme: 5 * time.Second})
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	if _, err := kume.UyeOl(context.Background(), &kumepb.UyeOlIstek{DugumId: 3, Adres: ln.Addr().String()}); err != nil {
		t.Fatal(err)
	}
	id := uint64(1)
	for ; ; id++ {
		hedefler, _ := y.hedefDugumler(id, kume.CanliUyeler())

		if hedefler[0] == 3 || hedefler[1] == 3 {
			break
		}

	}

	basla := time.Now()
	err = y.Ekle(context.Background(), id, "yavas", make([]byte, vektor.Bayt))
	sure := time.Since(basla)

	if err != nil {
		t.Fatalf("Ekle başarısız: %v", err)
	}

	if sure < 2500*time.Millisecond || sure >= 4500*time.Millisecond {
		t.Fatalf("Beklenen ~3s zaman aşımı, alınan: %v", sure)
	}

	if depo1.Sayi() != 1 || depo2.Sayi() != 1 {
		t.Fatalf("beklenen depo1=1 depo2=1, alınan: %d %d", depo1.Sayi(), depo2.Sayi())
	}

}
