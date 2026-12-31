# Open-Engage • SDK’dan teslimata uygulama planı

30 Aralık 2026 · Tasarım ve uygulama sırası · İncelenen taban `1f1bce1` ve çalışma ağacındaki henüz commit edilmemiş kapasite, gönderim ve segment değişiklikleri.

**İlk sürümün vaadi** bir uygulama ve bir PostgreSQL 18 bağlantısıyla çalışan, müşterinin hangi olayın nerede beklediğini ve hangi karara yol açtığını görebildiği bir sistem. Başarı ölçüsü, tanımlı arızalar altında açıklanamayan kayıp olmadan sürdürülebilen uçtan uca iş yükü. Bu belge ileriye dönük bir öneridir. Aşağıda “mevcut” diye belirtilmeyen API, tablo, metrik ve davranışlar henüz teslim edilmedi.

| Belge | Uygulama sırasında yanıtladığı soru |
|---|---|
| [1. Yakalama ve SDK’lar](01-capture.md) | Ne zaman olay üretiriz, neyi saklarız, hangi cihaz veya süreç kapanırsa nasıl devam ederiz? |
| [2. HTTP, kimlik ve PostgreSQL](02-ingestion.md) | Hangi yanıt hangi kaydı silme izni verir, eşzamanlılık ve tekrarlar nasıl yönetilir? |
| [3. Segment, yolculuk, teslimat ve analitik](03-processing.md) | Kabul edilen olay nasıl tüketilir, hangi işlem ne zaman tekrarlanabilir? |
| [4. Test, gözlem ve sürüm](04-verification.md) | Bir kapasite veya dayanıklılık iddiası için hangi kanıtlar gerekir? |

[Ölçüm raporu](../2026-12-30-postgres-capacity.md) · [Önceki mimari kararlar](../2026-12-30-single-postgres-engagement.md) · [Mevcut API](../../specs/01-api-contracts.md) · [SDK davranışı](../../specs/05-ui-ux-and-sdks.md) · [Test stratejisi](../../specs/06-test-strategy.md)

## 1. Hangi sorunu önce çözüyoruz?

Bir sipariş ödemesi tamamlanıyor. Tarayıcı kapanıyor, telefon çevrimdışı kalıyor, PostgreSQL işlemi tamamlandıktan hemen sonra HTTP bağlantısı kopuyor. Ertesi gün SDK yeniden deniyor. Kullanıcı bu sırada e-posta iznini geri çekiyor. Sistem ödeme gerçeğini bir kez saymalı, doğru profile uygulamalı, segmenti güncellemeli ve izinsiz e-posta göndermemeli. Operatör her adımın sonucunu görebilmeli.

Bu nedenle ilk dikey dilim `order_completed` olacak. Ödeme için yetkili kaynak şirketin backend’i ve siparişle aynı işlemde yazılan olay kaydıdır. Web/Mobil tarafında `checkout_started` ve `purchase_confirmation_viewed` gibi gözlemler ayrıdır. Ekranın görünmesi ödeme kanıtı sayılmaz. İlk dilim ayrıca anonim ziyaret → tanımlama → satın alma → izin iptali → gönderim engeli akışını gerçek SDK ve sahte sağlayıcı üzerinden doğrular.

### Mevcut durum ve öncelik

| Bulgular | Ürüne etkisi | İlk müdahale |
|---|---|---|
| Web `_safeStore` ve iOS `enqueue` yazma hatasından sonra olumlu kuyruk sonucu döndürebiliyor. Android Room yoksa belleğe düşebiliyor. | Uygulama kapanınca sahibi olmayan kayıt kalabilir. | Kalıcılık sonucunu açık döndür, depolama hatası testi ekle. |
| SDK’lar dış `userId` tutuyor. İzin endpoint’i iç profil ID’si ve admin yetkisi istiyor. | Yerel onay ile sunucudaki izin farklı kalabilir. | Güvenilir backend üzerinden kullanıcıya bağlı işlem, yetki sınırını koru. |
| Çevrimdışı kuyruk sınırı 30 gün. Dedupe tablosunda varsayılan son kullanma 24 saat. | ACK kaybından sonraki uzun tekrar aynı iş etkisini üretebilir. | İlk gönderim ile sonucu belirsiz tekrarı ayır, süreleri müzakere et. |
| Hızlı ingestion yolu tek bir dış kimlik istiyor. Web/Mobil çoğunlukla `anonymousId` de üretiyor. | Laboratuvar sonucu gerçek SDK karışımına uygulanamaz. | Gerçek zarf seti çıkar, iki kimliği doğrulayarak hızlı yolu genişlet. |
| SDK’lar çoğunlukla 20 kayıtla flush ediyor. Varsayılan batch istek kotası 120/dk. | Tek ortak kota altında yalnızca tam 20’lik paketlerle ortalama 40 olay/sn, tekli çağrılar ve diğer kotalar hariç. | Paket boyutu dağılımını ölç, kota ve sunucu kapasitesini ayrı yönet. |
| Her uygun event bir journey sinyali üretiyor. Bir worker geçişi en fazla 100 sinyal alıyor. | Saniyelik tek geçişte 1.000 olay/sn için teorik açık en az 900 sinyal/sn olabilir. | Yaş ölçümü, sürekli sınırlı tüketim, güvenli ilgililik filtresi. |
| Kalite betiği Rust SDK’yı workspace ile çalıştırıyor. Dashboard testleri diğer SDK’ları kapsamıyor. | Gerçek istemci ve sunucu uyuşmazlıkları yeşil CI’dan geçebilir. | Dört istemci ve çalışan API ile sürüm matrisi. |

Kaynaklar [web](../../../sdks/web-js/src/index.js), [Android](../../../sdks/android/src/main/java/com/openengage/sdk/OpenEngageClient.kt), [iOS](../../../sdks/ios/Sources/OpenEngageSDK/OpenEngageClient.swift), [Rust](../../../sdks/server-rust/src/lib.rs), [ingestion](../../../crates/engine/src/ingestion/batch.rs), [worker kaydı](../../../apps/openengage/src/app.rs), [journey worker](../../../crates/engine/src/journeys/scheduling.rs), [kalite betiği](../../../scripts/check-quality.sh).

### Elimizdeki kanıt

- Önceki M1 testinde 250’lik paketler ve önceden tanımlı kullanıcılarla beş kısa koşunun medyanı 452 → 8.876 olay/sn. Bir milyon olay, 10 bin kullanıcı, 4 bin çağrı ile toplam süre 122,14 sn (8.187 olay/sn). Dedupe, olay ve sinyal sayıları eşit. Kotalar testte yükseltildi. HTTP, SDK ve eşzamanlı tüketiciler bu ölçüme dahil değildi.
- Ayrı bir milyon satırlık okuma verisinde 500 profilin tek koşul girdileri p50 79,13 ms. Tam üyelik hesaplama süresi buradan türetilemez.
- Bu plan için mevcut SDK testleri yeniden çalıştırıldı. Web 23, Android 7, Swift 8 ve Rust 16 geçti. Gerçek cihaz, çoklu sekme, çalışan API ile uçtan uca test, ani güç kaybı ve failover bu sayılara dahil değil. [Koşum ayrıntıları](04-verification.md).

## 2. Güvence sınırları

| Aşama | Kullanıcıya verilecek söz | İstisna ve kanıt |
|---|---|---|
| İş olayı | Kritik kayıtta iş verisi ve kaynak outbox aynı transaction içinde | Üretici bu entegrasyonu kurmazsa SDK çağrısından önceki boşluk ölçülemez. |
| Yerel kayıt | `persisted` yalnızca yerel depolama işlemi başarıyla bitince | Depolama temizliği, cihaz kaybı, kaldırma ve işletim sistemi kısıtları ayrıca açıklanır. |
| İletim | Desteklenen süre içinde aynı ID ve içerikle en az bir kez deneme | Çevrimdışı süre, izin, kapasite ve yeniden çalışma şartlarına bağlı. |
| Sunucu | Başarılı öğe onayı yalnızca PostgreSQL commit sonrasında | Yanıt kaybolabilir. Tekrar aynı etkiyi üretmemeli. |
| İşleme | Her gerekli tüketici için kalıcı iş veya kanıtlanmış ilgisizlik | Tekrarlar, crash ve lease devri aynı mantıksal etkiyi ikinci kez uygulayamaz. |
| Sağlayıcı | Tek mantıksal gönderim, politika kontrolü, belirsizliğin açık kaydı | İdempotency veya sorgulama desteği olmayan sağlayıcıda hem otomatik tekrar hem sıfır çift gönderim vaat edilemez. |
| Alıcı | `delivered` ancak kanalın tanımlı teslim kanıtıyla | `accepted`, açılma ve tıklama ayrı sonuçlardır. |

Başarılı yerel kayıt, sunucu kabulü, segment güncellemesi ve kullanıcıya teslim farklı zamanlarda olur. Her birinin süresi ve hata sayacı ayrı tutulur. Sessiz kayıp sıfır hedefi, bu sınırlar içindeki kayıtların mutabakatına uygulanır. Kasten engellenen, süresi geçen veya silinen kayıtlar başarı sayılmaz.

## 3. Hedef topoloji

```text
Web / Android / iOS                       Müşteri backend’i
yerel kalıcı kuyruk                        iş işlemi + outbox → Rust SDK
          └────────────── HTTPS ─────────────────────┘
                              ↓
          kimlik / yetki / limit / öğe doğrulama
                              ↓
           PostgreSQL transaction • en çok 250 öğe
     dedupe + kimlik + event + epoch + gerekli işler
            ↓ commit                         ↓
      öğe bazlı makbuz            lease ile iş alan tüketiciler
                                  ├─ segment → geçiş
                                  ├─ journey → gönderim defteri
                                  ├─ connector → teslimat
                                  └─ analitik → zaman dilimi özeti
                                                   ↓
                 izin / bastırma / sıklık → sağlayıcı → geri bildirim
```

Tek binary varsayılan olarak HTTP ve worker’ları birlikte çalıştırır. Gerektiğinde aynı binary ayrı rollerde başlatılabilir. Kalıcı koordinasyon PostgreSQL’de kalır. SDK’nın yerel deposu ve entegratörün kendi iş veritabanı platformun sunucu bağımlılıklarını artırmaz. Temel kurulum için Kafka, Redis, ClickHouse, zorunlu eklenti veya ikinci PostgreSQL veritabanı yoktur.

## 4. İş paketleri ve bağımlılıklar

Her satır bir iş paketi. Birbiriyle uyumlu küçük PR’lara ayrılır. Bağımlılık sütunu geçiş için gereken kanıtı belirler. Test tasarımı uygulamayla birlikte başlar. Takvim, ekip kapasitesi ve donanım belirlenmeden tarih taahhüdü verilmez.

| Sıra | Paket ve sorumlu alan | Önkoşul | Çıkış kanıtı |
|---|---|---|---|
| 0 | A01 sözleşme ve ortak test verisi · API + SDK | Mevcut dört SDK | Eski/yeni sürüm matrisi, gerçek HTTP’de bugünkü hataların tekrarı |
| 0 | A02 olay kataloğu ve kaynak güveni · Ürün + SDK | A01 taslağı | Sipariş ve istemci gözlemi ayrı, şema ve izin sahipleri belirli |
| 0 | V01 sayaç ve yük aracı · Platform | A01 taslağı | SDK kaynaklı ID listesinden deftere kadar doğrulanabilir başlangıç ölçümü |
| 1 | A03 izin ve oturum · Kimlik + Güvenlik | A01, A02 | Yanlış kullanıcıya işlem yok, geri çekme ve yeniden giriş testi |
| 1 | A04 tarayıcı · Web | A01, A03 arayüzü | Çoklu sekme, kesinti ve v1 taşıma testleri |
| 1 | A05 Android · Mobil | A01, A03 arayüzü | Room ve WorkManager süreç ölümünden sonra devam ediyor |
| 1 | A06 iOS · Mobil | A01, A03 arayüzü | Disk hatası, yeniden açılış ve arka plan yükleme testleri |
| 1 | A07 Rust ve kaynak outbox · Server SDK | A01, A02 | İş işlemi, kısmi paket ve bağlantı kopması örneği |
| 1 | B01 HTTP ve makbuz · API | A01 | Eski istemciyle geriye uyumlu sonuçlar, sıkı doğrulama |
| 1 | B02 dedupe ve veri ömrü · Storage | B01 taslağı | Süre sınırı, çakışma, ACK kaybı ve silme testleri |
| 2 | B03 kabul kontrolü ve pool · Engine | B01, V01 | 429/503 ve kuyruk gecikmesi altında kontrollü yavaşlama |
| 2 | B04 gerçek SDK paketleri ve kimlik · Engine | A03, B02, B03 | Çift kimlik, karma batch ve referans sonuç paritesi |
| 2 | B05 fiziksel depolama · Storage | B02, V01 | Geç event, partition rollover, otomatik bakım ve maliyet raporu |
| 2 | C01 güvenilir tüketim · Workers | B02, V01 | Worker ölümü sonrası kayıpsız toparlanma ve adil iş paylaşımı |
| 3 | C02 segment bağımlılıkları · Audience | C01, B04 | Tam hesapla sıfır fark, süre dolumu hedefi |
| 3 | C03 journey ve gönderim · Messaging | C01, A03 | Sağlayıcı belirsizliği, yarışlar, tek mantıksal gönderim |
| 3 | C04 paylaşım ve analitik · Data | B05, C01 | Geç veri, yeniden hesaplama, silme ve yeniden oynatma paritesi |
| 3 | C05 işletim ve onboarding · Console | A03, B01, C01 | Yeni kurulumda ilk doğrulanmış olay ve hata teşhisi |
| 4 | V02 arıza ve kapasite · QA + Platform | A01–C05 ilgili dilimleri | Uzun koşu, kontrollü arızalar, sıfır açıklanamayan fark |
| 4 | V03 dağıtım ve kurtarma · Release | V02 | Eski kuyruk yükseltmesi, geri dönüş ve yedekten geri yükleme provası |

**İlk PR sırası** ortak veriyi genişlet → mevcut HTTP ve SDK davranışını sabitle → yerel başarısız yazma ve yanlış ACK regresyonlarını düzelt → yetki ve izin uyumsuzluğunu kapat → ödeme dikey dilimini çalıştır. Performans optimizasyonları bu testleri değiştirmeden geçmeli. Mobil, web ve sunucu çalışmaları ortak sözleşme dondurulduktan sonra paralel yürüyebilir.

## 5. Yatırım kararları

1. Birinci hedef 1 milyon profil, 100 milyon saklanan event, kademeli olarak 1.000 aktif segment, sürekli 1.000 olay/sn, 60 saniyelik 5.000 ve ardından 10.000 olay/sn yükleri. Tüm değerler aynı anda test edilmeden birleşik kapasite ilan edilmez.
2. Analitik gecikmesi veya CPU/IO baskısı özet tabloları ve sorgu bütçesine rağmen işlemsel hedefleri bozuyorsa opsiyonel ClickHouse deneyi aç. Tek yönlü, yeniden oluşturulabilir projeksiyon, silme kontrolü, gecikme göstergesi ve PostgreSQL’e dönüş zorunlu.
3. Ölçülen pik alanı istemci tamponunu ve PostgreSQL’in güvenli yazma kapasitesini sürekli aşıyor, bağımsız tüketiciler uzun replay istiyorsa Kafka benzeri kalıcı akış katmanını ayrı bir mimari kararla değerlendir. İlk kalıcı kabul noktası, sıra, offset ile iş etkisi, kimlik bölümleme ve tekrar sözleşmesi yeniden kanıtlanır. İki servise koordinasyonsuz çift yazma yapılmaz.
4. Saniyede bir milyon olay ayrı bir dağıtık sistem hedefidir. Yalnızca 500 bayt ham veriyle günde 43,2 TB üretir. Önce müşteri talebi, saklama süresi ve birim maliyet doğrulanır. Bu planda o kapasiteye ulaşıldığı varsayılmaz.
