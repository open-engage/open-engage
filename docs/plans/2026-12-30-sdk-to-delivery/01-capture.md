# 1 · Olay üretimi ve SDK güvenilirliği

[Ana plan](README.md) · [Sunucu protokolü](02-ingestion.md) · [Doğrulama](04-verification.md)

## A01 — Tek sözleşme, dört istemci

[Ortak fixture](../../../crates/contracts/fixtures/wire.json), [API bölümleri 4–5](../../specs/01-api-contracts.md) ve [SDK bölümleri 2–3](../../specs/05-ui-ux-and-sdks.md) aynı PR’da değişmeli. Mevcut sözleşmede mobilde kalıcı kayıt şartı, depolama hatasında belleğe düşme, 4xx’te tüm paketi silme ve başarısız identify sonrası bütün bekleyenleri düşürme gibi birbirini etkileyen kararları yeniden ele al. Davranış değişikliğini sürümlendir. Eski bir uygulamanın yeni alanları kabul ettiğini varsayma.

### Durum makinesi

```text
capture → doğrulama ve izin → yerel işlem → persisted → in_flight
             ↓                   ↓                        ├─ accepted / duplicate
        not_queued        storage_failed                   ├─ rejected / quarantined
                                                          ├─ retry_wait → in_flight
                                                          └─ blocked / unknown
persisted veya retry_wait → revoked / expired / evicted
```

- `persisted` cihazdaki depolama işleminin başarıyla tamamlandığını belirtir. `memory_only` yalnızca açık tercih ile, ayrı sonuç olarak döner. `queued:true` kalıcı modda saklanmamış kayıt için dönemez. Yeni detaylı API durum, ID ve güvenli hata nedeni döndürür. Mevcut çağrıları adaptörle koru, kırıcı değişikliğe ana sürüm ver.
- `flush()` çağrı başındaki son yerel sıra numarasına kadar çalışır. Sonradan gelen olaylar sonucu sonsuza kadar geciktirmez. Dönen özette onaylı, tekrar, reddedilen, engelli, ertelenen ve belirsiz sayıları ayrı. `shutdown(deadline)` yeni kabulü durdurur, bekleyenleri kalıcı bırakır.
- Yerel sıra anahtarı `(sourceNamespace, installationId, queueSeq)`. `messageId` iş olayı için sabittir. Anahtar yenilenince aynı kaynağın kuyruğu kalır. Sunucu, ortam veya kaynak değiştiğinde eski kuyruk başka hedefe taşınmaz. Namespace içinde anahtarın kendisi tutulmaz.
- Önerilen yerel kayıt alanları: şema sürümü, değişmez UTF-8 zarfı, byte sayısı, kimlik dönemi, izin sürümü ve amaç, bağımlı identify sırası, olay zamanı, kaydetme zamanı, ilk gönderim denemesi, deneme sayısı, sonraki deneme, lease ve durum. Sadece protokolün izin verdiği alanlar wire’a çıkar. Yetki token’ı, secret ve tüm HTTP başlıkları kayda eklenmez.
- Aynı yerel ID ile aynı zarf tekrar verilirse mevcut makbuzu döndür. Farklı içerikte `id_conflict`. Uygulamanın sonradan değiştirebileceği nesne referansı yerine enqueue anının değişmez kopyasını sakla. Bozuk tek satırı izole et, arkasındaki geçerli kayıtları kurtar. Raporlarda ham zarf gösterme.

### Batch ve retry algoritması

1. Önce izin ve kimlik bağımlılıklarını denetle. Hazır kayıtları sıralı ve sınırlı oku. Bir kimlik dönemi için bir aktif drain. `identify` sonrasındaki bağımlılar doğrulanmış ACK gelene kadar çıkmaz. `alias` ve `reset` için de sınır belirle.
2. İlk sürümde mevcut SDK üst sınırlarını koru. Tek öğe 32.768 bayt, paket en çok 250 öğe ve 400.000 bayt. UTF-8 ile gerçekten gönderilecek JSON’u ölç, kök nesne, virgüller ve kaçışlar dahil. Farklı platformların yeniden serileştirmesi sınırı aşmamalı.
3. 20 öğe, web 10 sn, mobil 30 sn mevcut başlangıç değerleri. Ön planda düşük hacimli etkileşim için kısa gecikme modunu ayrı ölç. Hedef, çevrimiçi hazır istemcide capture → ilk gönderim p95 ≤1 sn. Pil ve istek maliyeti için standart modu koru. Toplu aktarımlarda doluluk, ağ ve 429 sinyaline göre ayarla. İstemci beklemesi sunucu SLO’suna karıştırılmaz.
4. Paket üyelerini ve ilk deneme zamanını ağdan **önce** atomik işaretle. HTTP sırasında yerel transaction veya UI kilidi tutma. Süresi geçen lease aynı ID’lerle geri alınır. Eski lease sahibi yeni gönderimi silemez. Başarıyı yalnızca gönderilmiş sıra numarası ve lease üzerinden uygula.
5. [Makbuz tablosunu](02-ingestion.md) kullan. Üstel bekleme başlangıcı 1 sn, tavanı 60 sn, mevcut jitter 0–200 ms. Büyük kesintide istemcilerin aynı anda uyanmasını önlemek için jitter dağılımını yük altında sınayıp sürümlendir. `Retry-After` ve sonraki deneme zamanı yeniden başlatmada korunur. Saat geri giderse otomatik tekrar güvenlik süresini uzatma.
6. Varsayılan 5.000 kayıt / 4 MiB / 30 gün bir üst sınır. Hangisi önce dolarsa politika uygula. 10 olay/sn’de adet sınırı 500 saniye, ortalama 1 KiB’de byte sınırı yaklaşık 410 saniye sağlar. Bu yüzden “30 gün offline” garantisi verme. Yeni güvenilir modda doluysa yeni kabulü açıkça reddet. Eski en-eskiyi-düşür modunda her tahliyeyi bildir. Uçuştaki kaydı, izin iptalini ve kimlik bariyerini sessizce düşürme. İzin işlemleri için ayrı, küçük, öncelikli alan ayır.
7. Kapanış, ağ kaybı ve güç tasarrufunda yeniden çalıştırma zamanını işletim sistemi belirler. Uygulamanın yeniden açılmaması, tarayıcı verisinin silinmesi ve cihaz kaybı için kaynak backend outbox’ı dışında kesin teslim sözü verilmez.

## A02 — Olay kataloğu ve doğru yakalama

Her olayın sahibi, üretildiği kesin an, izin amacı, güven düzeyi, kimlik tipi, şema sürümü, tekrar anahtarı, veri ömrü ve tüketicileri tanımlanır. Katalog makinece doğrulanır ve SDK örnekleriyle birlikte sürümlenir.

| Olay | Kaynak ve tetik | Tekilleştirme | Geçersiz örnek |
|---|---|---|---|
| `product_viewed` | Görünür ürün ekranı, route + görünüm örneği | Görünüm başına sabit ID | Her render’da yeni olay |
| `checkout_started` | Sepetin checkout sürecine ilk geçişi | Checkout denemesi ID’si | Butona her tıklama |
| `order_completed` | Backend’de ödeme durumunun başarılı geçişi | Sipariş geçişine kaydedilmiş olay UUID’si | Tarayıcıdaki teşekkür sayfası |
| `order_refunded` | Backend’de doğrulanmış iade işlemi | İade ID’si başına kalıcı UUID | Kısmi iadeleri sipariş ID’siyle birleştirmek |
| `notification_opened` | Doğrulanmış mesaj ile gerçek etkileşim | Mesaj, cihaz ve etkileşim tanımına göre | Bildirim alınmasını açılma saymak |

- Ürün ve kampanya ID’leri, para birimi, tamsayı alt birim tutarı, zaman dilimi, null/eksik farkı ve izinli enum’lar şemada sürümlenir. Mevcut `order_completed.total` raporları için uyum katmanı ve para birimi testi olmadan alanı değiştirme. Olay zamanı UTC’de saklanır. Cihaz saati, sunucu alım zamanı ve işleme zamanı ayrıdır.
- Kaynağın güvenini API anahtarı veya doğrulanmış sunucu oturumu belirler. İstemcinin kendini “backend” diye işaretlemesi yetki sağlamaz. Finansal ve ödül tetikleyen olaylar doğrulanmış kaynak allowlist’i ister. Otomatik toplama başlangıçta kapalıdır.
- Otomatik toplama eklenirse yalnızca açık izinli route şablonları ve etiketli bileşenler. SPA geçişi, yeniden render, tarayıcı geri dönüşü, mobil lifecycle ve deep link için tekillik kuralı yaz. Form girdisi, DOM metni, clipboard, ham URL query/hash, erişim token’ı ve serbest referrer varsayılan olarak alınmaz. Kampanya parametrelerini tek tek izin listesine al.
- Geliştirmede şema ihlali alan ve çözüm önerisi döndürür. Üretimde seri olmayan değerler, aşırı derinlik, taşan sayılar ve geçersiz zaman açık ret alır. Şema uyumluluğunu önce gözlemle, sonra kaynak bazlı zorunlu hale getir. Eski SDK kuyruğu okunabildiği sürece desteklenen şemaları kaldırma.

## A03 — Kimlik, yetki ve izin

Mevcut [profil işlemi](../../../apps/openengage/src/http/handlers/profiles.rs) `post_consent` için `Scope::Admin` ve iç profil anahtarı bekliyor. SDK’ların çoğu uygulamanın verdiği dış ID ile write key taşıyor. [Cihaz ve gelen kutusu](../../../apps/openengage/src/http/handlers/workflows.rs) da profil bağlamını doğrulamalı. Bu uyumsuzluğu istemciye admin anahtarı vererek çözme.

1. İlk sürümde müşteri backend’i kendi oturumundan kullanıcıyı belirlesin. Sunucu tarafındaki sınırlı izinli işlem dış ID’yi canonical profile çözsün. Yeni kullanıcıya bağlı endpoint’ler eklenene kadar desteklenmeyen doğrudan işlemler açıkça `requires_backend` dönsün. Admin API’si geriye uyumlu kalır.
2. Devamında güvenilir backend’in ürettiği kısa ömürlü, hedef uygulama ve kullanıcıya bağlı oturum ile `/me` kapsamı tasarla. İzin, cihaz, inbox, okundu ve etkileşim işlemleri için farklı yetenekler kullan. İstemcinin serbest `user_id` parametresiyle başka profili seçmesine izin verme. Token sona ererse doğru kullanıcıyla yenilenene kadar beklet. Üyelik birleşmesi ve silmede yeniden doğrula.
3. Anonim → identify → bağlı olaylar. `identity_quarantined` kabul edilen olayda kimlik çakışması uyarısıdır. Profil sahipliği kanıtı sayılmaz. Bağımlı özel işlemler bekler. Başarısız identify yalnızca kendi kimlik döneminin bağımlılarını etkiler. Eski olaylara yeni kullanıcının ID’si yazılmaz.
4. `reset` oturum ve kimlik dönemini değiştirir. Logout sırasında eski token ve cihaz bağı koparılır. Bekleyen kayıtlar eski izin ve kimliğiyle güvenli olarak tamamlanır veya politika gereği iptal edilir. Yeni kullanıcı öncekinin izinlerini devralmaz. `forgetLocal` eski kimlik, kuyruk ve geçici yükleme dosyalarını temizler. Sunucu silme başvurusu ayrı, yetkili bir işlemdir.
5. Analitik toplama izni, kanal pazarlama izni ve zorunlu servis olayları ayrı amaçlardır. Herhangi bir grant’in tüm olayları açtığı mantığı kaldır. Bilinmeyen amaçta hassas/opsiyonel yakalamayı kapat. İptali yerelde önce işle, bekleyen ilgili kayıtları bloke et, gönderimden önce tekrar denetle. Yerel politika yazılamazsa olumlu yanıt verme ve bu oturumda kapalı kal. Yeniden başlatmada doğrulanamayan izinle devam etme.
6. İptali sıradan event kuyruğuna bağımlı kılma. Sunucu makbuzu gelene kadar ayrı, kalıcı ve idempotent senkronizasyon kaydı tut. Sürüm çakışmasında eski grant yeni iptali geçersiz kılamaz. Yeni grant için güncel açık kanıt gerekir. Offline cihazdaki iptal sunucuya ulaşana kadar uzaktaki gönderimler durdurulamayabilir. UI yerel ve sunucu durumunu ayrı göstermeli.

**Kabul** iki kullanıcı aynı cihazı sırayla kullanır, ilk kullanıcının ACK’i gecikir, izin iptal edilir, uygulama kapanır, yeni kullanıcı giriş yapar. Eski kuyruk yeni kullanıcıya bağlanmaz. Sunucu iptali işledikten sonra yeni gönderim çıkmaz. Kimlik çakışması inbox veya cihaz erişimi vermez.

## A04 — Web JS

Değişim alanı [index.js](../../../sdks/web-js/src/index.js), tip bildirimleri ve [testler](../../../sdks/web-js/test/sdk.test.mjs).

- **Kısa vadeli düzeltme.** `_safeStore` sonucunu çağırana taşı. Yazma, JSON dönüşümü veya kota hatasında `_enqueue` başarı dönmesin. Düzenlenen kimliği ve kuyruğu eski tutarlı duruma getir. Hata callback’i exception atsa da kayıt durumu değişmesin. SSR ve `persist:false` sonuçlarını ayrı test et.
- **Depolama.** Her eklemede tüm `localStorage` dizisini yeniden yazmak yerine IndexedDB’de kayıt başına satır, metadata ve lease tut. Ekleme, sayaç, kapasite, kimlik ve sıra aynı transaction içinde olsun. Başarıyı transaction tamamlanınca bildir. Geçici blocked/versionchange ve erişim hataları için açık durum ver. [Tarayıcı saklama ve tahliye sınırları](https://developer.mozilla.org/en-US/docs/Web/API/Storage_API/Storage_quotas_and_eviction_criteria) destek matrisine girsin.
- **Çoklu sekme.** Atomik sahiplenme, süre ve artan lease sürümü kullan. Sekmeler arası bildirim yalnızca uyandırma ipucudur. `_removeBatch` içindeki ID kümesiyle bütün diziyi silme yaklaşımını bırak. Arka planda dondurulan sekmenin geç ACK’i yeni sahibin satırına dokunamamalı.
- **Geçiş.** Eski `openengage:*:v1` anahtarları global olduğundan hedef kaynağı belirsizse otomatik gönderme. Açık kaynak eşlemesi, tek taşıyıcı ve kalıcı taşıma işareti kullan. Sayı, sıra ve ID doğrulandıktan sonra eski kopyayı temizle. Aynı origin’de eski ve yeni sekmeler birlikteyse eski yazıcıları kapatmadan iki depoyu birden tüketme.
- **Tarayıcı yaşam döngüsü.** `visibilitychange` yalnızca hidden iken, `pagehide`, online ve geri dönüşte kontrollü flush. [sendBeacon](https://developer.mozilla.org/en-US/docs/Web/API/Navigator/sendBeacon) veya keepalive için kabul edilen ağ işi uygulama makbuzu değildir. Doğrulanmış yanıt yoksa yerel kaydı tut. Auth gerektiren isteği query string’e key koyarak çözme.
- **Kabul.** Chromium, Firefox ve WebKit’te gerçek iki origin. Üç sekmede eşzamanlı 1.000’er olay, sekme kapanması, sahibi değişen lease, dolu depo, eski dizi, bozuk JSON, offline reload, SPA geri dönüşü ve reset. Tek bir kesin ACK için bekleyen başka satır silinemez. Ana thread bloklama, enqueue p95 ve 5.000 satırdaki yazılan byte miktarını ölç.

## A05 — Android

Değişim alanı [OpenEngageClient.kt](../../../sdks/android/src/main/java/com/openengage/sdk/OpenEngageClient.kt), [QueueStore.kt](../../../sdks/android/src/main/java/com/openengage/sdk/QueueStore.kt), [FlushWorker.kt](../../../sdks/android/src/main/java/com/openengage/sdk/FlushWorker.kt).

1. Room v2’de kimlik dönemi, izin, sıra, kalıcı retry ve sayaçları ilişkilendir. Mevcut entity’de yorumda geçen benzersiz messageId indeksi tanımlı değil. Önce eski tekrarları içerik karşılaştırmasıyla ayır. Kaynak + ID üzerinde benzersizlik ve hazır iş indeksini ekle. Destructive migration kullanma.
2. `SharedPreferences.apply()` dönüşünü disk onayı sayma. Mevcut durumu tek seferlik transaction ile taşı. Onaydan önce kimliği ve kuyruğu birlikte yaz. Room açılamazsa açık `storage_failed`. Arka plandaki callback’lerde ham payload yerine kod ve sayaç ilet.
3. DAO `all()` yerine byte/adet sınırına kadar sıralı sayfa, süresi geçmişler için ayrı indeksli temizlik. Ekleme ve kapasite kontrolü aynı transaction. HTTP sırasında Room transaction’ı açık kalmasın.
4. Süreç yeniden yaratıldığında worker, güvenli uygulama konfigürasyonundan client kurabilsin. Bellekte singleton yokluğu kalıcı başarısızlığa dönüşmesin. Kısmi ilerlemede sırada iş varsa takip işi planla. `KEEP` ile yarışan son enqueue için kuyruk boşluğu ve tekrar planlama kanıtı iste. [WorkManager zamanlaması](https://developer.android.com/develop/background-work/background-tasks/persistent/getting-started/define-work) kesin zaman taahhüdü vermez.
5. **Kabul.** API 24, 34 ve desteklenen güncel sürümde cold start, process kill, Doze, force-stop ve kullanıcı yeniden açması, uçak modu, aynı anda foreground flush + worker, disk dolması, yükseltme, token yenileme ve kullanıcı değişimi. İzin iptali dönüşünden hemen sonra öldürülen süreç eski grant ile açılmamalı.

## A06 — iOS

Değişim alanı [OpenEngageClient.swift](../../../sdks/ios/Sources/OpenEngageSDK/OpenEngageClient.swift), [QueueStore.swift](../../../sdks/ios/Sources/OpenEngageSDK/QueueStore.swift), [Transport.swift](../../../sdks/ios/Sources/OpenEngageSDK/Transport.swift) ve Lifecycle.

1. `store.append` hatasında başarıyı kaldır. Sıra ve bellekteki görünümü geri al. Disk yazısı gerçekleşmiş fakat sonucu belirsizse dosyayı aynı ID ile yeniden oku. Dosya kilitli veya korumalıyken geçici hata ile kayıt yokluğunu ayır.
2. İlk düzeltmede JSONL uyumunu koru. Sonraki adımda yerel SQLite transaction’larında kayıt, onay, kimlik ve izinleri birleştir. v1 dosyasından satır satır, sıra ve ID korunarak taşı. Yarım son satırı raporla. Eski dosyayı ancak doğrulanmış geçişten sonra kaldır. Yedek dışlama, dosya koruması, saklama ve logout temizliği ekle.
3. Mevcut `data(for:)` ile tek başına background garantisi verme. [Apple background session](https://developer.apple.com/documentation/foundation/urlsessionconfiguration/background%28withidentifier%3A%29) için dosyadan upload, delegate, kalıcı task → paket eşlemesi, host completion handler ve relaunch sonrası görev uzlaştırması uygula. Aynı paket ön plandan tekrar başlatılmasın. Zorla kapatmada son güvenli nokta yerel kayıt.
4. **Kabul.** Swift testine ek olarak simülatör ve fiziksel cihazda ekran kilidi, yeniden başlatma, dosya koruması, bozuk son satır, app suspension, tamamlanma callback’i kaybı, kısmi ACK ve arka plandan dönüş. Ana thread’de senkron dosya taraması veya ağ bekleme olmasın.

### Mobil push ve inbox ortak teslimatı

Cihazın işletim sistemi ve token sağlayıcısı ayrı alanlar. iOS cihazı FCM de kullanabilir. Belirsiz token’ı `COALESCE(provider,'fcm')` ile tahmin etme. Kaynağı doğrulanmış eski kayıtları taşı, diğerlerini yeniden kayıt için işaretle. Token rotasyonu, logout, yeniden kurulum ve aynı cihazdaki iki hesapta eski hesaba erişim olmamalı. Bildirime tıklama ve inbox okuma kaydı kendi idempotency anahtarını taşır. [Sağlayıcı testleri](03-processing.md) geçmeden gerçek push hazır rozeti açılmaz.

## A07 — Rust server SDK ve iş olayı outbox’ı

[Client](../../../sdks/server-rust/src/lib.rs) tekli metotlarda çağrı içinde ID üretiyor. Aynı metot yeniden çağrılırsa yeni ID üretilebilir. `batch` çağrı içinde ID’leri koruyor fakat sonraki chunk hata verdiğinde önceki başarıların dış çağırana aktarımı eksik kalabilir.

- Geriye uyumlu options/builder ile tekli çağrıda `messageId` ve özgün timestamp verilebilsin. Boş ve eksik 2xx’i `unwrap_or_default` ile olumlu sonuç yapma. Hata alanlarını ve single `409 duplicate_event` sonucunu typed olarak taşı. Her chunk için orijinal indeksler, onaylananlar, belirsizler ve hiç denenmeyenlerle birlikte kısmi sonuç dön.
- Varsayılan istemci await tabanlı kalsın. Gizli bellek kuyruğu ekleme. Sınırlandırılmış eşzamanlılık, timeout, cancel ve yeniden deneme bütçesi uygula. SDK içi denemeler ile kaynak worker denemeleri çarpılarak kontrolsüz tekrar fırtınası üretmesin.
- PostgreSQL kullanan örnek müşteri uygulamasında sipariş geçişi ve `source_outbox` satırı aynı yerel transaction içinde yazılır. `business_transition_id` benzersiz, `message_id` ve zarf değişmez. Relay işi kısa lease ile alır, ağ çağrısını işlem dışında yapar, kesin makbuzla tamamlar. İşlemin rollback’i event de üretmez. Başka veri tabanı kullanan müşteriye aynı sınırı kendi transaction mekanizmasıyla kurması anlatılır.
- **Kabul.** Sipariş commit öncesi çökme → sıfır event. Commit sonrası relay öncesi çökme → yeniden açılışta tek event. İkinci chunk ACK kaybı → tüm ID’ler korunur, ilk chunk tekrar ücretlendirilmez, kullanıcı iki kez yolculuğa girmez. İptal edilen future sonrası kaynak outbox uzlaşana kadar kaydı tutar.
