# 4 · Ölçüm, arıza testleri ve sürüm kararı

[Ana plan](README.md) · [SDK](01-capture.md) · [API ve depolama](02-ingestion.md) · [İşleme](03-processing.md) · [Mevcut test stratejisi](../../specs/06-test-strategy.md)

## V01 — Kanıt toplama ve otomasyon

### Başlangıç durumu

Bu plan hazırlanırken mevcut dört yerel test takımı çalıştırıldı. Bu sonuçlar başlangıç çizgisidir. Aşağıdaki ek testler ve kapasite hedefleri gelecekteki sürüm koşullarıdır.

| Kapsam | Repo köküne göre komut | Sonuç ve sınır |
|---|---|---|
| Web | `npm --prefix sdks/web-js test` | 23 geçti. Node testleri tarayıcı yaşam döngüsünü kanıtlamaz. |
| Android | `gradle -p sdks/android testDebugUnitTest` | 7 geçti. Gradle 8.14, geçici SDK kopyası, iki Robolectric testi dahil. İlk kopyada ortak fixture eksikti. Aynı dosya eklenerek yeniden çalıştırıldı. |
| iOS | `swift test --package-path sdks/ios` | 8 geçti. Ayrı scratch dizini ve macOS XCTest kullanıldı. iOS arka plan çalışması ayrıca doğrulanacak. |
| Rust | `cargo test --locked -p open-engage-sdk` | 16 geçti. Gerçek ödeme transaction’ı ve sunucuyla uçtan uca kanıt ayrıca gerekli. |

[CI](../../../.github/workflows/quality.yml) ve [kalite betiğine](../../../scripts/check-quality.sh) bağımsız sonuç veren aşamalar ekle. Ortak fixture tek kaynaktan gelir. Fixture bulunamazsa test geçersizdir. Çalışmayan platform sürüm raporunda yeşil görünemez.

1. **PR** dört SDK birim testi, eski/yeni wire fixture, API + PostgreSQL 18, deterministik saatli timeout ve kısmi kabul, örnek uygulama derleme, migration ve geriye uyumluluk. İlgili SDK paketi kurulup tüketici örneği çalıştırılır. Repo içinden görünen ancak pakette bulunmayan dosyaları yakala.
2. **Birleştirme** yayınlanmış son istemci ↔ aday sunucu, aday istemci ↔ önceki sunucu, aday ↔ aday. Temiz cihaz ve disk üzerinde bekleyen v1 kuyruğu. İzin, anahtar rotasyonu, şema değişimi ve kimlik geçişi. Her kombinasyonda sözleşme sürümü ve desteklenmeyen davranış görünür olmalı.
3. **Gece** Chromium, Firefox, WebKit, Android emülatör ve iOS simülatör ile gerçek HTTP, kesinti, çoklu sekme, crash, saat değişimi ve 5 dakikalık kapasite kontrolü. Kaynak kısıtında testleri sırala, eksik kapsamı açıkça göster.
4. **Sürüm** desteklenen en eski ve güncel OS, fiziksel Android/iOS, güç tasarrufu, disk baskısı, uygulama güncellemesi, kontrollü push sandbox ve sağlayıcı test hesabı. Gerçek müşteri verisi, üretim API anahtarları veya üretim hedefleri kullanma. Desteklenen platform ve sürüm tablosunu sonuçlarla birlikte yayımla.

### Bir olayın hesabı

Test üreticisi göndermeden önce deterministik bir manifest yazar. Her sentetik olay için kaynak alanı, benzersiz mesaj kimliği, iş kimliği, beklenti, planlanan zaman, kimlik dönemi, izin sürümü, beklenen segment geçişi ve mantıksal gönderimler tutulur. Retry ayrı deneme olarak kaydedilir. Beklenti referans modeli ürünün hızlı yolunu çağırmaz.

| Kesit | Doğrulama |
|---|---|
| İş kaynağı → SDK | Commit edilmiş siparişler ile outbox anahtarlarını iki yönlü karşılaştır. Rollback olmuş siparişin olayı yok. Yerel denemeler depolanmış, açık reddedilmiş veya belgeli geçici durumda. |
| SDK → API | Ağ kesilirse aynı mesaj kimliği korunur. İstemcide tamamlanan her öğenin geçerli bir makbuzu var. Cihazdan silinmiş ve sonucu belirsiz kayıt kritik hata. |
| API → PostgreSQL | Kabulü bildirilmiş benzersiz anahtarlar eksi kalıcı kanıt boş. Ters farkı düşen yanıtlarla eşleştir. Her mantıksal anahtar için beklenen sayıda kayıt ve doğru içerik. Salt satır sayısı yeterli olmaz. |
| PostgreSQL → karar | Nihai üyelik, sürüm ve beklenen geçişleri karşılaştır. Birleşen dirty işleri ve ilgisiz sinyalleri referans modelinde hesaba kat. Her event bir gönderim gerektirmez. |
| Karar → sağlayıcı | Beklenen mantıksal işler tekil defterle eşleşir. Engelli hedefe sıfır çağrı. Sağlayıcı kabulünü bağımsız sunucu kayıtlarından kontrol et. Belirsizlik, deneme, kabul ve teslim ayrı sayılır. |
| Saklama → silme | Karşılaştırmayı silme öncesi de çalıştır. Silme talebi ve ömür sonunu ayrı sonuç olarak doğrula. Test manifestini üretimde kalıcı kişisel veri deposuna dönüştürme. |

Büyük koşuda manifesti anahtar aralıklarına böl, sıralı iki yönlü fark ve çokluk kontrolü yap. Ayrı test makinesinde tam kontrol çalıştır. Örnekleme yalnızca teşhis içindir. Kaynağı hiç gözlemlenemeyen olaylar için mutlak kayıpsızlık iddiası yok. Bir uygulama, kalıcı yazma başlamadan öldüyse kritik işin kanıtı müşteri outbox’ından gelmelidir.

### Gözlem ve alarm

- SDK’da yakalama sonucu, bekleyen adet ve byte, en eski yaş, depolama hatası, kapasite/TTL kaybı, flush süresi, öğe sonuçları ve tekrar nedeni. Bu telemetri aynı bozuk kuyruğa sınırsız yeni event eklemez. İzin ve gizlilik kuralları geçerli.
- API’de sunulan/işlenen istek ve öğe sayısı, kabul, tekrar, ret, 429/503, kısmi sonuç, paket doluluğu, fast-path oranı ve fallback nedeni, pool bekleme, sorgu, kilit, transaction ve commit süresi.
- DB’de WAL bayt/benzersiz olay, disk ve indeks büyümesi, checkpoint, vacuum, dead tuple, partition taşması, geçici dosya ve varsa replika gecikmesi. Worker’da hazır/leased/retry/dead/uncertain sayıları, en eski hazır iş, last progress, lease kaybı ve giriş/çıkış hızı. Planlı gelecekteki iş gecikmiş sayılmaz.
- Karar aşamasında commit → üyelik, bekleme → uyanma, karar → ilk deneme, webhook → defter, rapor watermark gecikmesi. Sağlayıcı teslim süresini uygulamanın kontrol ettiği gecikmeden ayır. Cihaz saati kaymışsa sunucu ile farkı gecikme olarak kullanma. Aynı süreçte monoton saat, makineler arasında senkronize ölçüm ve tahmini hata payı kullan.
- Etiketler sınırlı değer kümelerinden gelir. Kullanıcı, messageId, harici URL ve ham hata metni metrik etiketi olamaz. Ayrıntılı inceleme kısıtlı, redakte, süreli kayıtlar üzerinden yapılır.
- Önerilen ilk alarmlar kalıcı kanıtsız kabul veya yetkisiz gönderim için tek vakada durdurma, 5 dakika boyunca artan kuyruk ve aşılmış yaş hedefi için tüketici incelemesi, kalan 7/2 günlük disk için uyarı/kritik. Disk sınırında backfill ve ağır sorguları durdur, kritik işler için kapasite ayır, yeni kabule kontrollü 503 ver. Sırf alarmı susturmak için bekleyen işi silme.

## V02 — Gerçekçi kapasite ve hata matrisi

### Koşum düzeni

[Mevcut benchmark](../../../bench/scale/README.md) yalnızca ayrı PostgreSQL 18 test sunucusundaki tek kullanımlık DB’lerde çalıştırılır. Önce release modunda motor ölçümünü tekrarla. Aynı sürümle gerçek HTTP ve ardından SDK + çalışan worker + sahte sağlayıcı ölçümlerini ayrı tut. İstek başlatma hızını önceki yanıtın bitişine bağlamayan üretici kullan. Üretici geride kaldığında kaçırılan planlı başlangıçları ve istemci beklemesini raporla.

| Koşu | Girdi ve beklenen kanıt |
|---|---|
| Referans | 250 tanımlı kullanıcı olayı/paket, sabit veri seti, yükseltilmiş kota. Aynı makinede eski ve aday sürüm, beş kısa tekrar. |
| SDK | Dört SDK’dan kaydedilmiş sentetik gerçek zarflar. Tekli, 5, 20, 50, 250 ve byte/öğe sınırları. Her SDK ayrı ve birleşik. Gerçek SDK üretimiyle yük üreticisinin zarf tekrarını ayrı raporla. |
| Kimlik | İlk sentetik karışım %50 çift kimlikli track, %25 yalnız userId, %15 anonim, %8 identify, %2 alias. Ayrıca yeni profil ağırlıklı ve %1 kullanıcının %50 trafik aldığı koşu. Kimlik çakışmaları ayrı beklenen sonuçlar. |
| Politika | Varsayılan kota, açıkça boyutlandırılmış kota ve aşım koşuları. %0/1/10 tekrar, %1 bozuk kayıt, geç event, strict şema, ilgisiz ve eşleşen connector, aynı anahtar ve ayrı kaynaklar. |
| Birleşik | 1 milyon profil, başlangıçta 100 milyon olay, önce 100 sonra 1.000 aktif segment. Basit, zamanlı, negatif, birleşik ve JSON koşulları. Journey ve connector eşleşme oranları %0/1/100 ayrı. Eşzamanlı Overview, profil, preview, dışa aktarım ve retention. |
| Dayanıklılık | 1.000 olay/sn, 24 saat, sürümde 72 saat. 60 sn × 5.000, ardından ayrı deneyde 60 sn × 10.000. Giriş tamamen kesildiğinde ve 1.000/sn’ye döndüğünde toparlanmayı ayrı ölç. |

1.000 olay/sn kesintisiz yükte 24 saatte 86,4 milyon, 72 saatte 259,2 milyon **ek** olay oluşur. Başlangıç verisi, WAL, yedek, indeks, test manifesti ve boş alanı önceden bütçele. Ön kontrol geçmezse küçük koşuyu etiketle. Küçük veri sonucunu tam ölçek sonucu olarak yayımlama.

### Geçiş koşulları

[PERF-001…014](../../specs/06-test-strategy.md) korunur. Özet tablo en kritik eşikleri gösterir. 10.000 pik ve 1.000 segment birleşik deneyi ek ürün hedefleridir.

| Ölçüm | Geçiş |
|---|---|
| Normal yük ve 5.000 pik | 512 B–1 KB, seed 42. HTTP ACK p95 ≤150 ms, p99 ≤300 ms. Beklenen sağlıklı girişte 5xx, beklenmeyen ret ve kayıp sıfır. Çevrimdışı bekleme ve batch dolma süresi ayrıca raporlanır. |
| Segment | 100 kuralda event → üyelik p95 ≤5 sn, zaman aşımı en kötü ≤60 sn, preview p95 ≤5 sn. Yükte en eski dirty ≤60 sn, giriş durunca 60 sn içinde sıfır. |
| Gönderim | 64 paralel işte gate p95 ≤100 ms. Timer p95 ≤30 sn, event wait/exit ≤5 sn, gecikmesiz sahte sağlayıcıya ilk deneme ≤30 sn, webhook işleme ≤60 sn p95. |
| Kaynak | Profil GET p95 ≤50 ms. 5 dakikada ortalama ≥50 olay/commit, transaction başına ≤500. Küçük SDK paketleri bu koşulu sağlayamıyorsa B04 deneyini raporla. |
| Uzun koşu | Vacuum sonrası sıcak tablolarda ölü satır oranı <%20, son RSS birinci saat değerinin ≤1,25 katı. İş yükü sabitken sınırsız backlog veya bellek büyümesi yok. |
| Tutarlılık | 50 chaos tekrarı, açıklanamayan fark, yanlış profil, yetkisiz etki ve çift mantıksal gönderim sıfır. Bilinmeyen dış sonuçlar ayrı raporlanır, başarıya eklenmez. |

### Arıza enjeksiyonu

Her satır için kesme noktası, gözlenen istemci sonucu, DB kanıtı, tekrar kararı ve beklenen son durum otomatik doğrulanır. Ağ hatalarını kontrollü proxy ve sahte saatle oluştur. Veritabanı çökmesi ve disk sınırı deneylerini tek kullanımlık ortamla sınırla.

| Müdahale | Beklenen kanıt |
|---|---|
| Sipariş commit öncesi ve sonrası backend ölümü | Önce hiçbir olay yok. Sonra outbox yeniden başlıyor ve aynı ID ile tek iş etkisi oluşuyor. |
| Web depolama reddi, iki sekme, sayfa kapanışı, servis kesintisi | Yanlış persisted yok. Başka sekmenin satırı kaybolmuyor. Beacon gönderildi diye kayıt silinmiyor. |
| Android süreç ölümü, iOS disk dolu ve arka plan completion kaybı | Yeniden açılışta kalıcı kayıt veya açık yazma hatası. Eski completion yeni oturumun kuyruğunu silemiyor. |
| Offline logout, yeniden giriş, iptal, cihaz token yenileme | A’nın olayı B’ye bağlanmıyor. İptal edilmiş amaçla yeni gönderim yok. Kimlik ve izin komutlarının başarısı ayrı. |
| 202 içinde karışık sonuç, eksik/tekrar indeks, yanlış messageId, bozuk JSON | Kanıtsız satır silinmiyor. Tek zehirli kayıt diğer kullanıcıları süresiz durdurmuyor. |
| 401, 413, 429 ve 503, uzun Retry-After, saat sapması | Yeniden yetkilendirme, gerektiğinde bölme ve bekleme uygulanıyor. Retry fırtınası ve sessiz kapasite kaybı yok. |
| İlk chunk commit sonrası bağlantı kesilmesi, son chunk rollback | Aynı paket aynı kimliklerle tekrar edilir. Kalıcı ilk dilim tekil, kalanlar bir kez tamamlanır. |
| Aynı ID, farklı içerik veya eşzamanlı 64 istemci | Yetki alanı dışı bilgi sızmıyor. Tek kabul, çakışmaya açık yanıt ve doğru kota. |
| 24 saat sınırının iki yanı, ilk geç gönderim ve belirsiz retry | Saklama ve dedupe kararları ayrı doğrulanır. Pencere dışı kör replay yok. |
| Deadlock, serialization retry, pool doygunluğu, WAL yazma sorunu | Başarısız commit için olumlu makbuz yok. İç retry yeniden kota yüklemiyor. Kurtarma sonrası ID farkı boş. |
| Worker claim, iş etkisi ve tamamlama arasında ölüm, lease aşımı | Eski sahip yeni sonucu ezemiyor. Tek geçiş ve tek mantıksal iş. |
| Segment sürümü değişimi, merge, geç olay, timezone sınırı | Tam hesapla aynı üyelik, kaçırılan expiry yok. Eski dirty kaydı yeni değişikliği silemiyor. |
| Sağlayıcı kabulü sonrası timeout, yinelenen veya ters webhook | Yeni kabul üretilmiyor. Belirsiz kayıt izlenebilir. Geç callback daha güçlü kanıtı geri almıyor. |
| Retention sırasında replay, restore sonrasında silinmiş profil | Açık iş referansı korunuyor. Silinmiş kimlik canlanmıyor. Eski izinle dış çağrı çıkmıyor. |

**Teslim edilecek ölçüm paketi.** Commit ve çalışma ağacı farkı, binary profili, SDK/OS ve PostgreSQL sürümleri, CPU/RAM/disk ve ağ, DB ayarları, veri tohumu, yük dağılımı, etkin kota, ısınma, tekrar sayısı ve maliyet. Her seri için N, p50/p90/p95/p99/max, zaman çizelgesi, giriş ve çıkış oranı, kalan kuyruk ve toparlanma. Yüzdeliklerin ortalamasını alma. Hataları histogramdan sessizce çıkarma. Kimlik farklarını sentetik örneklerle, SQL planlarını redakte ederek sakla. Bir milyon kabul başına işlem, saklama, yedek ve ağ maliyetini hizmet sağlayıcının gönderim ücretinden ayrı belirt.

## V03 — Yayın, geriye dönüş ve felaket kurtarma

### Uygulama sırası

| Dilim | Birleştirme kanıtı | Geri dönüş |
|---|---|---|
| 1. Fixture ve gözlem | Çalışan sunucu ile kayıp yanıt ve yanlış queued vakaları tekrar üretildi. Önceki istemci sonuçları sabit. | Yeni gözlem kapatılabilir. Mevcut wire biçimi aynı. |
| 2. Sunucuda eklemeli makbuz ve dedupe | Eski istemci aynı cevabı alır. Yeni alanlar yalnız yetenek bildirimiyle. Çift yazım ve süre geçişi test edildi. | Yeni biçimi yeni isteklere kapat. Daha önce vaat edilmiş tekrar penceresini sonuna kadar koru. |
| 3. İzin ve dört istemci | Yeni sürüme v1 kuyruk taşıma, işlem ortasında ölüm, yükseltme tekrarı ve ilk sipariş senaryosu geçti. | Sunucu eski sürümü destekler. Yeni kuyruğu okuyamayan binary’ye dönüş yerine uyumlu düzeltme yayınla. |
| 4. Hızlı yol ve tüketiciler | Aynı girişle referans farkı sıfır. Eski ve yeni worker aynı iş için çakışmıyor. | Yeni claim’i durdur, yürüyen lease’leri çöz, uyumlu tüketiciye geç. Hızlı yolu bağımsız kapat. |
| 5. Özetler ve otomatik bakım | Salt okunur karşılaştırma, kontrollü backfill, geçmiş veri aday raporu ve restore provası. | Okumayı ham kaynağa döndür. Temizliği durdur. Önceden silinmiş veri için yalnızca doğrulanmış kurtarma prosedürü uygulanır. |

Şema değişikliklerini ekle → uyumlu okuyucu/yazıcıyı yayımla → küçük checkpoint’li dilimlerle doldur → karşılaştır → kademeli aç → eski bağımlılıkları kaldır. Büyük indeks ve kilit beklemesini normal trafikle ölç. Kilit bütçesi aşılırsa ertele. Son eski istemci kuyruğu ve verilmiş makbuz sözleşmesi bitmeden eski alanı kaldırma. Cihaz sürümleri uzun süre yaşayabileceği için açık minimum destek ve sonlandırma takvimi yayımla.

Kontrollü ortamlarda önce sentetik kaynak, sonra seçili kaynakların %1, %10, %50 ve tamamı. Küçük kurulumlarda tek test kaynağı ve tüm kurulum yeterli. Seçim kullanıcı akışını iki sözleşmeye bölmemeli. Her basamak bir yoğun trafik dönemi ve mutabakat görür. Yanlış ACK, açıklanamayan kayıp, izin ihlali veya çift iş etkisinde yayını hemen durdur. Gecikme veya backlog hedefi bozulursa önce yeni optimizasyonu kapat, ölçümü tekrarla. Güvenli izin kontrolü ve kalıcı kabul şartı her durumda korunur.

### PostgreSQL arızası ve hizmet düzeyi

- **Tek sunucu** kalıcı tablolarda WAL, fsync ve senkron commit ayarlarını doğrula. PostgreSQL işlem çökmesi, disk kaybı ve bölge kaybı ayrı deneyler. Tek disk tamamen kaybolduğunda yerel commit yedekten sonraki tüm veriyi garanti edemez. Kurulumda bu sınır açıkça görünür.
- **Yedek ve PITR** yedeği farklı arıza alanında tut, arşivin ilerlemesini ve geri açılabilirliğini izle. Mevcut PERF-009 hedefi en fazla 5 dakika veri kaybı penceresi. Üç tam prova ile geri dönüş süresinin medyanını ve GB/sn değerini yayımla. Kuyrukların yetişmesi ve dış dünyayla mutabakat süresini ayrıca ölç.
- **Daha sıkı kurulum** [senkron PostgreSQL replikasyonu](https://www.postgresql.org/docs/18/warm-standby.html) ayrı bir işletim profili olabilir. Bağımsız disk, doğru standby seçimi, eski primary’yi yazmaya kapatma, bağlantı kesildiğinde durma politikası ve failover sonrası ACK farkı test edilir. Sağlıklı replika yokken dayanıklılığı sessizce düşürme. Gecikme ve yazma kullanılabilirliği maliyetini yayımla.
- **Restore sırası** dış çıkışları ve tüketicileri kapat → izole ortama yükle → şema, anahtar, denetim ve son sağlıklı commit’i doğrula → yedeğin ilerisindeki silme/iptal kayıtlarını güvenilir kaynaktan yeniden uygula → önceki sağlayıcı sonuçlarıyla karşılaştır → belirsiz işleri ayır → sentetik olayla doğrula → kademeli aç. Eksik silme veya izin geçmişi varsa etkilenen dış gönderimler doğrulanana kadar durur. Makbuzu alınmış ve istemciden silinmiş olayları yeniden üretmek için bağımsız kaynak gerekebilir.

### Sürüm kararı

- [ ] SDK sahipleri her platformda paket kurma, çevrimdışı kuyruk, sürüm geçişi ve gerçek HTTP kanıtını ekledi.
- [ ] API ve storage sahipleri makbuz, kota, dedupe, süre ve transaction arıza matrisini imzaladı.
- [ ] Kimlik ve gizlilik sahipleri iki hesap, iptal, silme, paylaşım ve restore testlerini doğruladı.
- [ ] Mesajlaşma ve veri ekipleri kalıcı iş, üyelik, dış hedef, analitik eşitliği ve belirsiz sonuç raporunu sundu.
- [ ] Platform ekibi hedef donanım, veri hacmi, maliyet, arıza sınırı, sürdürülebilir hız, pik süresi ve toparlanma sonuçlarını yayımladı.
- [ ] Release sorumlusu temiz kurulum, önceki sürümden yükseltme ve geri dönüşü prova etti. Kanıtlanmayan kapasite ve platformlar destek tablosunda açıkça işaretlendi.
