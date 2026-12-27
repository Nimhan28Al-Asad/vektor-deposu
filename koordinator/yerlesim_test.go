package koordinator

import (
	"errors"
	"testing"
)

// y
// sayac = make(map[int]int)

// for id := uint64(1); id <= 10000; id++ {
// 	y, err := y.canliDugumler(id, canlilar)
// 	if err != nil || len(y) != 2 || y[0] == y[1] {
// 		t.Errorf("canliDugumler hatalı:%v", y)
// 	}
// 	for _, d := range y {
// 		sayac[d]++
// 	}
// }

// }func TestHedefBugünler(t *testing.T) {
// 	hedef, err := y.hedefDugumler(id, canlilar)

// }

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
