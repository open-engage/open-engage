# 2 · HTTP kabulü, tekrarlar ve PostgreSQL

[Ana plan](README.md) · [İstemci davranışı](01-capture.md) · [Tüketiciler](03-processing.md) · [Test planı](04-verification.md)

## B01 — HTTP sınırı ve makbuz sözleşmesi

İncelenecek dosyalar [auth.rs](../../../apps/openengage/src/http/auth.rs), [ingest.rs](../../../apps/openengage/src/http/handlers/ingest.rs), [parsing.rs](../../../crates/engine/src/ingestion/parsing.rs), [single.rs](../../../crates/engine/src/ingestion/single.rs), [batch.rs](../../../crates/engine/src/ingestion/batch.rs) ve dört SDK transport’u.

### İstek akışı

1. Request ID üret, endpoint ve kaynak sınıfını etiketle. Yük dengeleyici ve uygulamanın body, başlık, yavaş istemci ve toplam süre sınırlarını birlikte test et. Üretimde HTTPS. Auth ve bağlantı kotasını pahalı ayrıştırmadan önce uygula. Ham token, zarf ve URL’yi loglama.
2. Browser için aynı origin reverse proxy yolu ve izin verilen origin’lerle doğrudan gönderim seçeneği sun. Mevcut Rust route kayıtlarında açık [CORS](https://developer.mozilla.org/en-US/docs/Web/HTTP/Guides/CORS) yapılandırması görünmüyor. Framework ve proxy davranışını gerçek OPTIONS ile doğrula. Yalnızca gerekli metodlar, başlıklar, `Vary: Origin` ve request ID, kota, Retry-After için expose listesi. CORS yazma key’ine kullanıcı yetkisi kazandırmaz.
3. API anahtarının sahibi, ortamı ve sadece gerekli kapsamı doğrulanır. Browser/mobile anahtarı gizli kabul edilmez. Bearer, X-Write-Key ve desteklenen Basic biçimi için pozitif/negatif uyumluluk testleri. Kaynak başına iptal, rotasyon ve kötüye kullanım bütçesi. Tüm hatalı anahtarları tek global kilitle sağlıklı trafiği engelleyecek şekilde birleştirme.
4. Mevcut server sınırları tek kayıt 32.768, batch 512.000 bayt ve 2.500 öğe. Sınır aşıldığında gövdeyi tamamen belleğe alma. Okuma zaman aşımı veya ağ hatasını `413` diye sınıflandırma. Sıkıştırma ancak CPU maliyeti ve açılmış boyut limiti ölçüldükten sonra, ilk sürümde mevcut JSON yolunu koru.
5. Kök `context` ve `integrations` bugün handler’dan engine’e taşınmıyor. Desteklenen alanları öğe önceliğiyle birleştir, derinlik, etkin öğe boyutu ve gizliliği yeniden değerlendir. Büyük kök nesneyi 2.500 kez klonlama. Desteklenmeyen yönlendirmeyi sessizce yok sayma. `integrations:false` veya hedef engeli uygulanamıyorsa ilgili aktarımı güvenli şekilde durdur. Onay hiçbir durumda sunucunun izin veya hedef politikasını genişletmez.
6. Kötü batch şekli ve bilinmeyen tür bugün tüm isteği reddedebilir. İlk aşamada bunu sözleşmede belirt. Yeni sürümde bağımsız validasyon hatalarını indeksli öğe reddine taşı. Bozuk JSON, kimlik doğrulama ve gövde limiti istek seviyesinde kalır. Timestamp sınırları, snake_case event adı, kimlik uzunlukları ve JSON tipleri ortak fixture ile doğrulanır.

### Alındı belgesi

Mevcut batch cevabı `202` ve `received / accepted / duplicates / rejected / errors[]` taşır. HTTP 202 tek başına hiçbir satırı silmez. Sunucuda `identity_quarantined` kabul edilmiş kaydın uyarısıdır. `schema_violation` reddedilir. Bir öğede birden fazla alan hatası olabilir. Mevcut [partial fixture](../../../crates/contracts/fixtures/wire.json) bir duplicate sayıyor ancak duplicate için indeks taşımıyor. Bu veriyi yeni biçime zorla çevirmek eski istemcileri yanıltır.

- Önce sürüm pazarlığı ekle. Eski v1 sayımlarını ve `errors[]` alanlarını koru. Yeni istemci yetenek bildirdiğinde `results[]` ile her giriş indeksine tek sonuç, messageId, durum, güvenli kod, gerekiyorsa event_id ve uyarılar ver. Kimlik veya PII sızıntısı yaratacak profil bilgilerini public yanıtına ekleme.
- Yeni biçimde N giriş için 0…N−1 indekslerinin her biri tam bir kez bulunur. Her messageId gönderilen girişle eşleşir. Sayımlar negatif olmayan tam sayı ve toplam N olmalı. Alan hataları aynı indeks altında birleşir. Sıra değişse de indeksle eşleştir. Eksik veya çelişkili makbuzda satır silme, aynı ID’lerle dene ve tekrarlayan protokol hatasını operatöre göster.
- Eski v1 yanıtında toplamlar ve reddedilmiş öğelerin benzersiz indeksleri tutarlıysa kesin reddedilenleri ayır, kalanları “kabul veya tekrar” olarak kapat. Eksik duplicate indeksi üzerinden keyfi hangi satırın ilk kez işlendiğini tahmin etme. Tekilliği doğrulanamayan kimlik işleminin ardındaki yetki gerektiren adımlar için ayrı doğrulama gerekir.
- `request_id` taşımayı izler, `messageId` olayı tekilleştirir. `event_id` veritabanı kimliğidir. Retry’da yeni request ID normaldir. Birden fazla commit içeren çağrıda 5xx veya bağlantı kopması önceki chunk’ların geri alındığını göstermez.

| Durum | SDK eylemi | Sunucu ve operasyon |
|---|---|---|
| Geçerli single 200 veya batch 202 | Kesin öğeleri lease ve sıra ile kapat | Commit öncesi olumlu yanıt yasak |
| Single 202, `accepted:false` | Başarı sayma, şema hatasını bildir | Redakte karantina, profil veya dedupe rezervasyonu yok |
| Single 409 `duplicate_event` | İlgili ID için tekrar sonucu, yeni ID üretme | Batch duplicate indeksli olmalı. Genel 409 tüm paketi onaylamaz. |
| Kimlik çakışması | Uyarıyı koru, bağımlı özel işlemleri beklet | Merge, yeni yetki veya ikinci event üretme |
| 400/415/422 | İçerik hatasını ayır, zehirli kaydı sınırlı izolasyonla reddet | Uyumlu öğeleri geri kazan. Üst zarf hatasında sınırsız bölme yok. |
| 401/403 | Yeni güvenilir modda kaynağı duraklat ve anahtar yenilenmesini bekle | Yetki yükseltme yok, başka hedefe gönderme yok, TTL ve izin hâlâ geçerli |
| 410 | Nedeni ayırt et, silme/iptalde tekrar oynatma kapalı | Yetkili silme ve veri ömrü kuralı uygula |
| 413 | Birden çok öğeyi sıra ve kimlik sınırını koruyarak böl | Tek aşırı büyük kaydı yerel hatayla ayır, sonsuz deneme yok |
| 429 | `Retry-After` uygula, yeni paralel drain açma | Kota anahtarını ve en erken güvenli zamanı belirt |
| 408, 5xx, ağ kesilmesi, okunamayan 2xx | Belirsiz sonuç, sınırlı backoff ve aynı kimlik | Commit edilmiş olabilir. Geçici kapasite sorunu için 503 ve retry ipucu ver. |

**Geçiş koşulu.** `01` ve `05` içindeki eski kalıcı 4xx silme kurallarını ve “her response’da rate header” şartını sürüm bazında güncelle. Başarısız auth’ta hassas quota bilgisini açıklama. Önce çift biçim okuyabilen sunucu, sonra istemciler. Yeni zorunlu alan gelmeden eski kuyrukların azami ömrü ve sürüm kullanımı gözlenir.

## B02 — Tekilleştirme ve tekrar penceresi

[DDL](../../specs/02-database-schema.sql) içinde `ingest_dedupe` hem event UUID’sini hem dolu message ID’yi benzersiz tutar. Varsayılan `expires_at` 24 saattir. [Insert ve lookup](../../../crates/storage/src/ingestion.rs) süreyi doğrudan filtrelemiyor. Fiziksel silme gerçekleşene kadar bir kayıt çakışabilir. Buna güvenerek sınırsız idempotency vaat etme.

**Önerilen ilk politika**

- Hiç gönderilmemiş olay için ilk teslim son tarihi, yerel 30 gün ile sunucunun ham olay saklama sınırının küçüğüdür. 7 günlük sunucu 20 günlük ilk gönderimi kabul etmek zorunda değildir. Kesin ret nedeni görünür kalır.
- İlk ağ denemesinden önce `first_attempt_at` kalıcı yazılır. Belirsiz tekrar sonu, ilk deneme + sunucunun garanti ettiği dedupe süresi − saat sapması ve ağ güvenlik payıdır. Daha kısa yerel süre ve iptal kuralları önceliklidir. Eski istemcide ilk deneme bilgisi yoksa güvenli şekilde uzlaştır veya bloke et. Süre bitince yeni ID ile otomatik tekrar yok.
- Sunucu yetenek yanıtı kaynak, saklama, dedupe, gövde, zaman sapması ve makbuz sürümünü PII olmadan bildirir. Mevcut kayıtlar için verilmiş süreyi yeni konfigürasyonla kısaltma. Eski SDK’nın 30 günlük tekrar davranışı için yükseltme öncesi kapasite ve sürüm politikası gerekir.
- Uzun kesintide kritik işlemler için güvenilir backend’e bağlı, sınırlı toplu durum sorgusu öner. Sonuç `committed / rejected / unknown`. Kayıt yokluğu hiç kabul edilmediğinin kanıtı değildir. Ödeme gibi işlemlerde uzun ömürlü business transition anahtarı ve kaynak outbox mutabakatı uygula. Yetkisiz anahtarlar başka kullanıcı veya kaynak geçmişini okuyamaz.
- Aynı ID, farklı içerik için sürümlü canonical alan kümesi ve güvenli içerik özetiyle `id_conflict`. HTTP deneme zamanı ve request ID özete girmez. PII, dış kullanıcı kimliği veya credential’ı dedupe anahtarı olarak kullanma. Silme ve retention etkisini incele. Mevcut küresel benzersizliğin kaynak bazına geçişi için ayrı veri göçü gerekir. İlk dalgada UUID ve mevcut global davranış korunur.
- Şema reddi dedupe anahtarını tüketmez. Düzeltilmiş kayıt aynı ID ile ilk defa kabul edilebilir. Daha önce kabul edilmiş olayın değiştirilmesi ayrı bir düzeltme olayıdır. Birden fazla temsil biçimindeki aynı UUID için bir etkiden fazlası yasak.

**Kabul.** 23 saat 59 dakika, 24 saat 1 dakika ve fiziksel temizlik sonrasını ayrı ayrı dene. Gönderilmeden geçen 25 saat ile gönderilip ACK kaybolan 25 saat ayrı vakalar. Zamanı enjekte et. Aynı ID ile 64 eşzamanlı istek, UUID gösterimleri, farklı payload, toplu/single yarışı ve uygulama yeniden başlatma sonunda en fazla bir kabul edilmiş iş etkisi.

## B03 — Kota, kaynak adaleti ve aşırı yük

[admission.rs](../../../crates/engine/src/ingestion/admission.rs) mevcut sayaçları ayrı işlemde kontrol edip artırıyor. Single iç retry artık başarılı admission’ı yeniden çalıştırmıyor. HTTP üzerinden yeniden gelen çağrı ve kısmi batch farklı sorunlardır. Eşzamanlı kontrol ve artış arasındaki olası aşım miktarı henüz ölçülmedi.

| Katman | Birim | Zaman ve davranış |
|---|---|---|
| İstek koruması | istek, byte, eşzamanlı bağlantı, kaynak | Dedupe’den önce. Kötü istek ve tekrarlar da maliyet yaratır. |
| Kabul edilen olay kotası | yeni kabul edilen öğe | Dedupe ve şema sonucuyla aynı transaction. Duplicate ve ret sıfır. |
| Operasyonel kapasite | pool bekleme, WAL, boş disk, gecikmiş iş yaşı | Ölçülü yük düşürme, kritik işlemlere ayrılan kapasite, 503 |
| Mesajlama politikası | kişi, kanal, sağlayıcı girişimi | Ingestion’dan bağımsız limit ve muhasebe |

1. [Varsayılan limitleri](../../../crates/engine/src/ingestion/types.rs) ekranda gerçek efektif değerleriyle göster. `gerekli batch/dk = ceil(hedef EPS × 60 / ortalama doluluk)`. 1.000 EPS için 20’likte 3.000, 250’likte 240 istek/dk gerekir. 10.000 EPS × 60 sn için saniye ve dakika limitleri de aşılır. Saatlik limit tam 1.000 EPS’ye denk geldiğinden ek pik payı yoktur. Sessizce yükseltme.
2. Kaynak/ortam bazında anlık ve sürdürülebilir bütçe tanımla. Uygulama instance sayısı arttığında küresel hard limit katlanmamalı. Birden çok pencereyi sabit sırada kilitle ve koşullu rezervasyonu aynı commit’e bağla. Başlangıçta doğruluğu kolay kanıtlanan yöntem kullan. Tek sıcak satır darboğazında üst sınırı aşmayan önceden tahsisli dilimleri lease ve iade mantığıyla ayrıca test et. Yaklaşık sayaç hard limit olarak sunulmaz.
3. Chunk bütçeye sığmazsa o transaction’ın tamamını geri al. Önceki chunk’lar için kesin makbuz veya güvenli aynı-ID tekrarı sağla. Sonsuza kadar kotaya sığmayan pakete azami kabul edilebilir boyutu belirt. Aylık kabul/billing sayacı ve opsiyonel global istek kuralı varsa sözleşme ile uyumu ayrı test et.
4. Havuz varsayılanı 20. Süreç başına HTTP yazma, worker, konsol ve bakım işlerine sınırlı eşzamanlılık ver. Deney başlangıcı 8/6/3/1 aktif iş ve iki yedek bağlantı. İş başına gerçekte kaç bağlantı kullanıldığını ölçmeden eşzamanlılığı artırma. Tüm replikalar ve framework bağlantıları PostgreSQL bütçesine dahil.
5. [Vault](../../../crates/engine/src/security/vault.rs) ve [KDL](../../../crates/engine/src/security/runtime.rs) aynı pool’u kullanırken bir transaction içinde ikinci checkout ihtimalini test et. 1–2 bağlantılı regresyonda profil + PII yazımı kilitlenmemeli. Aynı DB için uygun işlemleri mevcut bağlantıda yürüt. Anahtar yok etme kayıtlarının geri yükleme güvenliğini koru. Farklı DSN desteğini bozma.
6. Sınırsız kanal veya bellekte bağımsız kuyruk açma. Bekleyen istek sayısı/baytı sınırlı, deadline dolunca yazılmamış işe 503 dön. Başlamış commit’in sonucu belirsizse hiçbir koşulda “kesin reddedildi” deme. Önce export ve backfill’i yavaşlat, sonra riskli kaynakları kıs. İzin iptali, unsubscribe, silme ve sağlayıcı makbuzları için ayrılmış yol bırak. Normal moda dönüşte alt eşik ve gözlem süresi kullan.
7. Testte aynı anda 64 istemciye son 10 birimi kullandır. Başarılı yeni kayıt ≤10, kabul sayacı kalıcı yeni kayıtlarla eşit. Kısmi retry ve başarısız commit sonrasında sayaç sızıntısı olmasın. Ayrı kaynak trafik altında servis alabilsin.

## B04 — Yazma maliyetini gerçek SDK trafiğinde düşür

[Mevcut hızlı yol](../../../crates/storage/src/ingestion.rs) bilinen dış ID’li track kayıtlarını tek transaction’da topluyor. [Normal yol](../../../crates/engine/src/ingestion/records.rs) kimlik, PII, schema ve connector davranışı için referanstır.

1. İlk olarak neden bazlı sayaç ekle. `anonymous_only`, `dual_id`, `unknown_owner`, `pii`, `strict_schema`, `connector`, `duplicate`, `mixed_call`, `signal_conflict`. Uygunluk oranını hem paket hem olay sayısıyla, geri alınan yazıları ayrıca ölç.
2. İki kimlikte dış ve anonim kimlikleri mevcut normalizasyonla hazırla. Dedupe ardından tür/değer sırasıyla kimlikleri ve sıralı profilleri kilitle. Aynı aktif canonical sahibi, anonim süresi, silme ve merge durumu yeniden kontrol edilir. Anonim süre yenileme ve geçmiş bağlantısı korunur. Eksik, farklı, taşınmış veya süresi dolmuş sahipte normal yola dön. Sırf hız için `anonymousId` kaldırılmaz.
3. PII sınıflandırması properties, traits, context ve iç içe dizilerde tek politikaya bağlanır. Vault gereken kaydı şimdilik normal işle. Alan değerlerini loglama. Saklanmayan metadata ve izin verilmeyen anahtarlar için parite testi ekle.
4. Aktif tek bir connector bugün tüm paketleri hızlı yoldan çıkarabiliyor. Gerçek eşleme fonksiyonuyla event adı, hedef türü, segment bağı ve kaynak izinlerini değerlendir. İlgisiz akış hızlı yolu kapatmasın. Eşleşme belirsizse normal yol kullan. Eşleşen akış için kalıcı outbox ile aynı atomiklik ve sanitize davranışı kanıtlanmadan optimizasyon açma.
5. Şema ve flow versiyonunu chunk için bir kez seç, kilit beklemesi sonrasında doğrula. Basit ön kontrol ile kesin uygunsuzlukta spekülatif dedupe yazısını önle. Negatif önbellek kararı tek başına fan-out veya şema kontrolünü atlayamaz. Aynı paket içinde heterojen gruplamayı ancak identify/alias bariyeri, görünür sıra, atomiklik ve hata indeksleri korunuyorsa uygula.
6. `01` eşzamanlı küçük çağrıları birleştirmeyi öngörüyor. Bugün 250’lik işlem tek batch içindedir. Ayrı bir deneyde aynı yetki alanındaki uyumlu küçük track çağrılarını 5 ms veya 250 kayıt veya byte sınırında kapat. 50 öğe yoğun yükte verim hedefidir. Düşük trafikte bekleme zorunluluğu yaratma. Her isteğe yalnızca kendi sonucu döner. Zaman aşımı ve bir hatalı kayıt diğer taleplerin sonucunu kirletemez. Bu davranış için spec değişikliği onaylanmadan varsayılanı değiştirme.
7. Her optimizasyon ayrı kapatılabilir. İki izole DB’de aynı deterministik girişleri normal ve hızlı yoldan geçir. Üretilen kimlikleri eşleyerek olay, dedupe, zaman, anonim yenileme, izin, merge, redaksiyon, dirty generation, sinyal sırası ve connector iş sonuçlarını karşılaştır. Canlı ortamda karşılaştırma ikinci yazma veya gönderim üretmez.

## B05 — Saklama, partition ve maliyet

[Partition bakımı](../../../crates/engine/src/maintenance.rs) bugün ile üç gün sonrasını hazırlar. Bootstrap dünle başlar. API’den daha eski geçerli olaylar default partition’a düşebilir. [Retention worker](../../../crates/engine/src/security/runtime.rs) var olan işi alıyor. İncelenen worker kaydında düzenli `retention.purge` üreticisi bulunmadı. [Silme kapsamını](../../../crates/storage/src/security/retention.rs) terminal tablolarla karşılaştır.

- Her UTC günü için tek scheduler anahtarı, kaçırılan günlerin telafisi, lease, dry-run, satır ve byte tahmini, durdurma ve audit. Yeni kurulumda politika görünür. Mevcut kurulumda birikmiş veriyi ilk yükseltmede topluca silme. Aday raporu, yedek/geri yükleme provası ve yapılandırılmış etkinleştirme adımı koy.
- Kabul penceresindeki eksik geçmiş günleri düşük hızla oluştur. Default satır sayısını, en eski gününü ve taşıma süresini izle. Taşıma ve ATTACH için kilit bütçesi, doğrulanmış sınır koşulu ve rollback testi. Eski default kayıtları da kapsa. [PostgreSQL partition bakımı](https://www.postgresql.org/docs/18/ddl-partitioning.html) sırasında aktif yazıları ölç.
- Dedupe, karantina, journey sinyalleri, kullanım sayaçları, job geçmişi, webhook, connector ve provider kayıtları için ayrı ömür matrisi oluştur. Her satırda sahip, zaman sütunu, terminal durumlar, en eski açık bağımlılık, replay ihtiyacı, silme ve denetim gereği bulunur. Bir günlük ham partition’ı düşürmek diğer tablolardaki kopyaları temizlemez.
- Küçük silme dilimlerini ayrı transaction’larla yap. `retention_delete_all` çevresindeki dış transaction sınırını kontrol et. Tamamlanmamış ve belirsiz işlere yaşa göre kör silme uygulama. Dedupe’yi tarihe göre bölmek global ID benzersizliğini bozabilir. İlk sürümde global anahtar kalır. Yeni indeksler sadece EXPLAIN, gerçek WAL ve disk karşılaştırmasıyla eklenir.
- PII içerebilen müşteri tanımlı messageId’lerin göçü, saklama sonu ve silme taleplerinde bağlantının nasıl koparılacağını tasarla. Silinen profilin eski kimlik veya bekleyen iş üzerinden geri yaratılmasına karşı geri yükleme testi yap. Eski veri erişimi ile tekrar önleme ihtiyacı çeliştiğinde minimum kalıcı kanıtı ve silme politikasını açıkça belirle.
- Boyutlandırma raporunda heap, TOAST, her indeks, WAL, arşiv, backup, vacuum ve boş alan ayrı. Önceki 1.124 bayt/olay örneği 1.000 EPS’de yaklaşık 97 GB/gün eder. Bu ölçümde sinyaller tüketilmedi. Canlı kapasite planı için 24 saatlik ölçümü tablo ömürleriyle birleştir. Alarmı “kalan gün” ve tahmin hatasıyla ver.
