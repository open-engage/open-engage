# Open-Engage · Stitch uygulama ve düzeltme raporu

29 Aralık 2026 · [Stitch 16224502689391426209](https://stitch.google.com/projects/16224502689391426209) · [Önceki uygulama planı](../plans/2026-12-29-stitch-complete-implementation.md)

[Önce ve sonra galerisi](../research/stitch-16224502689391426209/after/index.html) · [Ölçümler](../research/stitch-16224502689391426209/after/measurements.json)

**Sonuç.** Yedi ekranın ortak yerleşimi, denetimleri ve veri bağlantıları düzeltildi. 28 ekran ve genişlik birleşiminde belge düzeyinde yatay taşma gözlenmedi. Galeride ayrıca 13 etkileşim durumu ve önceki sürümden 7 ekran var. Görseller yerel inceleme içindir. Bağlantılar Git ile başka bir bilgisayara taşınmaz.

## İnceleme sınırı

Stitch MCP ile son değişiklik zamanı 04:57:57 UTC olan projede yedi ekran ve bir tasarım sistemi doğrulandı. Yerel referanslar `docs/research/stitch-16224502689391426209/` altında. 0–6 numaralı HTML dosyaları, DESIGN.md ve önceki oturumun sentetik verilerle ürettiği dokuz PNG birlikte incelendi. PNG'ler aynı klasördeki `before/` dizinine kopyalandı. Bunlar yerel inceleme materyali, Git dışında. Görüntüler 10.12–10.15 arasında alındığından son kaynak kod değişikliklerinin bazılarını içermeyebilir. Bir durumun görüntülenmemesi o özelliğin hiç uygulanmadığı anlamına gelmez. Aşağıdaki notlar görüntü gözlemini, kod bulgusunu ve kabul koşulunu ayrı tutar.

**Sürüm farkı.** İnceleme başında localhost:8080/readyz başarılı, ancak giriş ekranının yüklediği dosya `app-CN6B2OFV.js`. Yerel üretim manifesti `app-DIjVmACS.js` gösteriyor. Docker uygulaması 08.01'de oluşturulmuş. Önceki görsel kontrolün 18080 sunucusu kapalı. Bu nedenle 8080 görüntüsü güncel kaynak için kabul kanıtı sayılamaz. Son kontrol 18081 üzerinde ayrı bir PostgreSQL veritabanı, sentetik kullanıcılar ve yeni üretim paketi `app-DAjVbPRr.js` ile yapıldı. 8080 üzerinde dağıtım yapılmadı.

## Ortak kök nedenler ve uygulama kararı

| Önem | Kanıt | Değişiklik ve kabul ölçütü |
| --- | --- | --- |
| Yüksek | Temel Card varsayılan dikey boşluğu ve iç dolgusu 32 px. CardTitle 18 px, geniş harf aralığı ve tümü büyük. Tablo kartlarında ek başlık ve açıklama ilk satırı aşağı itiyor. | Konsol kapsamında 16 px kart boşluğu, 15/20 px başlık, 12/16 px açıklama, tek çizgi. Veri tablosuna fazladan başlık veya ikinci kart eklenmez. |
| Yüksek | Input, NativeSelect ve Label taban stili 40 px, sadece alt çizgi ve büyük harf. NativeSelect sınıfı dış div üzerine gider. Sadece dış div'e yükseklik vermek iç select'i düzeltmiyor. | Gerçek giriş ve seçim elemanını 32 px, 12 px yatay dolgu, yüzey tonu ve tam kenarlıkla hizala. İkon ve hata alanını koru. Filtre satırında 8 px ara. |
| Yüksek | Portal ile açılan AlertDialog önceki tema seçicisine dahil değildi. Kanal bilgisinin içinde bağlantı olmasına rağmen pointer-events-none kullanılmış. | Portal renklerini tek kapsama taşı. Kanal paneli hover, tıklama, klavye ve Escape ile kullanılabilsin. Sağlayıcı ayarının varlığı bağlantı testini ifade etmesin. |
| Orta | Başlık ilk yüklemede ve URL filtresi değiştiğinde odak alıyor. Ekran görüntülerinde mavi dikdörtgen var. Ana içerikte 390 px genişlikte de 24 px kenar boşluğu var. | İlk açılışta ve sorgu değişiminde odağı çalma. Sayfa geçişlerinde erişilebilir odak sürsün. Küçük ekranda 16 px, diğerlerinde 24 px. |
| Orta | v2.14.0 örnek verisi sabit yazılmış. Menü butonları ve içerik 768–1024 px arasında aynı satıra sığmayabiliyor. | Sürümü sunucu paketinden al. Dar başlıkta aramayı ikonla aç. Her genişlikte aramaya, kanal ayarlarına ve hesap işlemlerine erişim sürsün. |

Ortak değişiklikler `apps/openengage/resources/css/app.css`, `resources/js/layouts/DashboardLayout.tsx`, `resources/js/components/shared.tsx` ve `src/http/handlers/dashboard.rs` içinde. Temel `components/ui` dosyaları korunuyor. PageHeader, FilterPanel ve StatusBadge ortak kalacak. Geometri ve renk yerel olarak aynı tanımı tekrar etmemeli. İkon çizimleri kapsam dışı.

## İlk incelemedeki bulgular ve kabul ölçütleri

### 0 · Genel bakış — Overview.tsx

- Dört KPI ve çift çizgi mevcut. Örnek ekranda sıfır aktif yolculuk yanında “live” ve “5 in flow” görünüyor. Yayın durumu, çalışan örnek sayısı ve aralık seçiminin hangi metriklere uygulandığı ayırt edilmeli. Kanal listesinde açılma ve tıklama için kaynağı olmayan yüzdeler üretilmemeli.
- 8/4 grafik ve kanal, 7/5 yolculuk ve etkinlik alanı. KPI kıvılcım grafiklerini, başlık ve sayıları ortak taban çizgisine oturt. Zaman ekseni UTC olarak anlaşılır olmalı. Dar ekranda açıklama, seçimler veya gösterge grafiği örtmemeli.
- Kabul için aralık değişimi, iki seri anahtarı, tek ve boş veri noktası, klavyeli araç ipucu, gerçek filtreyi taşıyan başarısız gönderim bağlantısı, yetki önizlemesi ve etkinlikten ayrıntıya geçiş incelenecek.

### 1 · Profiller — Profiles.tsx ve components/profiles

- 1440 ekranında okunabilir isim yerine uzun kullanıcı kodu iki kere görünüyor. Segmentler, etiketler ve profil özellikleri farklı sütun anlamlarına sahip. Ad varsa ana satırda ad, altında kısa kimlik. Ad yoksa tek kimlik. Gizlilik maskesi korunacak.
- 390 ekranında tablo yalnız ilk sütunları gösteriyor ve alt bilgi parçalanıyor. Filtreler kullanılabilir genişliğe yayılmalı. Mobil satır tüm kritik alanları ve seçimi erişilebilir kılmalı. Sayfalama dar alanda ikinci satıra bilinçli geçmeli.
- 720 px panelin başlığı sabit, kimlik ve zaman çizelgesi 4/8 oranında olmalı. Hızlı kayıt değişiminde eski kişinin bilgisi görünmemeli. Seçim, dışa aktarma, etiket ekleme, baskılama ve silme kapsamı gerçek yetkilerle çalışmalı. Silme onayı zayıflatılmamalı.

### 2 · Segmentler — SegmentBuilder.tsx, RuleBuilder.tsx, lib/segmentRule

- Düz kök grubu görsel olarak ikiye ayırmak her iki başlığı aynı bağlaca bağlıyor. Örnekte profil koşulları ALL, olaylar ANY ve gruplar arası AND. Sadece başlık değiştirmek yanlış hedef kitle üretir.
- Var olan iç içe kural ağacını kullan. Kullanıcı grup bağlacını değiştirdiğinde ilgili alt ağaç değişsin. Kayıtlı düz, olumsuz veya karma yapıları açarken anlam değiştirme. Özel JSON korunmalı. Görsel düzenleyici ve kaydedilen tanım aynı koşulu üretmeli.
- Boşlukları azaltmak için masaüstünde sıkı tek satır, dar ekranda etiketli alanlar. Tür seçimi ve doğrulama erişilebilir kalsın. Sağda sabit önizleme, değerlendirilen payda, kanal kırılımı, örnekler ve hata gösterimi. Kaydet, vazgeç ve geri dön akışlarında taslağı koru.

### 3 · Yolculuk — JourneyDetail.tsx, JourneyCanvas.tsx ve journeyGraph.ts

- Önceki görüntüde tetikleyici ve giriş düğümü aynı olay adıyla alt alta iki kez görünüyor. Yakınlaştırma ve mini harita eylem kutularını kapatıyor. Çıkış ilk görünüm dışında. Sağ panelde teknik bağlantı araçları asıl tetikleyici ve sıklık kuralının önüne geçmiş.
- Aynı mantıksal tetikleyiciyi bir kez göster. Farklı gerçek düğümleri silme. Yerleşimde dal merkezlerini, birleşim bağlantılarını ve seçilen düğümü ölç. Grafiği görünür bölgeye sığdır, pan ve zoom sonrası bağlantıları eşle. 340 px panel ve küçük ekranda sheet kullan.
- Kabul için dal ekle, düzenle, bağla, hedef seç, eksik dil uyarısından düğüme git, kaydet, doğrula, değişiklikten sonra eski doğrulamayı geçersiz kıl. Sessiz saat ve giriş sınırı yapılandırması kaydedilip tekrar açılmalı.

### 4 · İçe aktarma — Imports.tsx, ImportDetail.tsx, import-create-dialog ve import-steps

- “New Migration” ile “Imports & Migrations wizard” ve ikinci açıklama gereksiz tekrar. İlk ekranda iki kesikli boş alan bulunuyor. Sabit genişlikli adımlar dar ekranı aşabilir. Seçilemeyen span için tab rolü yanıltıcı.
- Tek başlık, kompakt sıra, yedi kaynak seçeneği, tek yükleme yüzeyi. Sütun örnekleri ve hedefleri aynı satırda. Stitch karşılaştırması özellikle üçüncü adımda yapılmalı. Önceki çekim sadece birinci adımı kapsıyor.
- Gerçek dry-run sonucu, geçerli satır sayısı, satır hatası sayfalama ve indirme, kaynak parmak izi, kimlik/izin özeti, duraklatma ve uzlaştırma incelenecek. Girdi değişince eski onay kullanılamamalı.

### 5 · Teslimat — DeliveryLogs.tsx

- Önceki görüntüde başlık, hata sayısı ve tablo farklı kayıt kümelerini tarif ediyor. “Delivery records” ara kartı gereksiz dikey alan açıyor. Permanent ve Replayable bir arada gösterilince operatör hangi eylemin uygun olduğunu anlayamıyor. Kodda yanıt yakalama durumu kayıt bazında mevcut.
- Başlık ve işlem alanından sonra tek filtre satırı ve kenardan kenara tablo. Durum, kanal, HTTP kodu ve yeniden deneme uygunluğu sunucuyla aynı sonuca bağlanmalı. Hata sayısı ile toplam ayrı gösterilmeli. Deneme adedi bir yerde bulunmalı.
- 520 px panelde maskeli istek, sağlayıcı yanıtı ve ayrı kopyalama. Gerçek veri yoksa açıklama. Gerekçeli vazgeçme, karma sonuç, sadece başarısızların seçili kalması, yetkisiz ve belirsiz gönderimlerin korunması zorunlu.

### 6 · Yönetişim — Usage.tsx ve components/console

- Büyük harfli kart başlıkları, gereksiz iç dolgu ve geniş sekmeler matrisi uzatıyor. Sabit rollerin onay kutusu gibi görünmesi düzenlenebilirlik izlenimi veriyor. Genişliği sabit OIDC alanları mobilde taşma riski taşıyor.
- Sekme ve URL eşlemesini, değişiklikleri kaydet/vazgeç çubuğunu, rol ve anahtar izinlerini koru. Statik izin hücresini simge ve erişilebilir metinle, düzenlenebilir hücreyi kontrollü seçimle göster. Üye, davet ve MFA adımlarını aynı hiyerarşide düzenle.
- Test senaryoları son sahip koruması, bekleyen davet, anahtarın yalnız bir kez gösterilmesi, iptal onayı, limit çakışması ve denetim kaydına geçiş. Yetki ve sunucu doğrulamaları korunacak.


## Uygulama ve doğrulama sonuçları

Orca üzerinde dört Muse Ember 1.1 ajanı yedi ekranı paylaştı. Segment ve yolculuk ile yönetişim için birer ikinci inceleme yapıldı. Koordinatör ortak yerleşimi, SQL filtrelerini, ekranlar arası geçişleri ve tarayıcı bulgularını ele aldı. Birleşik doğrulama bütün ajanlar teslim ettikten sonra başladı. İkon çizimleri ve `components/ui` altındaki temel shadcn bileşenleri değiştirilmedi.

| Ekran | Kod değişikliği | Gözlenen sonuç |
| --- | --- | --- |
| Ortak | `DashboardLayout.tsx`, `shared.tsx`, `app.css` ve gezinme verisi. Kartların iç boşluğu 16 px, ana alanın kenar boşluğu mobilde 16 px ve masaüstünde 24 px. Portal renkleri konsol açıkken sayfa gövdesinden devralınıyor. | 1440 px genişlikte içerik x=256 konumunda başlıyor. 232 px menü ve 24 px içerik dolgusu korunuyor. Üst şerit 52 px. 390 px genişlikte ana başlık x=16. Profil ve teslimat panelleri koyu temada RGB(24, 24, 27). |
| 0 · Genel bakış | KPI, grafik, kanal, yolculuk, etkinlik ve tanılama ayrı bileşenler. Gönderim oranları aynı aralıkta oluşturulan gönderimler üzerinden hesaplanıyor. UTC grafiği olay zamanını kullanıyor. Yayındaki yolculuk ile dönemdeki giriş sayısı ayrıldı. | Sıfır yayındaki yolculuk için etkinlik iddiası kalktı. Uzun içe aktarma kimlikleri saat sütununu taşırmıyor. 1024 px genişlikte KPI kartları iki sütun. Kanalın Review bağlantısı birleştirilmiş filtrelerle altı kaydı açtı. |
| 1 · Profiller | Filtreler, satırlar, toplu işlemler, kimlik biçimlendirme ve profil paneli ayrıldı. Birleşmiş profillerin olay toplamı zaman çizelgesiyle aynı kapsamı kullanıyor. Başarısız toplu işlemler ayrı tutuluyor. | Satırda ad ve kısa kimlik var. Ad özniteliklerde tekrarlanmıyor. Mobilde iletişim, izin, segment ve son olay tek hücrede. Arama ikonu giriş metnini örtmüyor. Panel 384 px yerine 720 px. İptal edilmiş izin hem listede hem panelde Suppressed olarak göründü. |
| 2 · Segmentler | `lib/segmentRule/sections.ts` kural gruplarını gerektiğinde oluşturuyor. Üst bağlaç ve bölüm bağlaçları bağımsız. NOT, iç içe derinlik, boş grup temizliği ve JSON gidiş dönüşü test edildi. | Aynı taslakta ALL seçimi 5 profilden 3, ANY seçimi 5 profilden 5 eşleşme verdi. Kural özeti OR olarak değişti. Discard onay açtı. 390 px genişlikte ad ve kaydetme satırları ayrıldı. |
| 3 · Yolculuk | Tek mantıksal tetikleyici, sığdırma, seçime odaklanma, varsayılan kapalı mini harita ve çıkış seçerek araya düğüm ekleme. Kardeş dalı ve eski hedefi koruyan ekleme testleri eklendi. | Altı düğüm ve iki dallı örnek çizildi. 1024 px genişlikte Inspect node 340 px panel açtı. 1440 px'e dönünce gizli modal kalmadı. Geniş ekranda ayarlar grafiğin yanında yer alıyor. |
| 4 · İçe aktarma | Tek başlık, yedi kaynak, dört adım, eşleme, dry-run sayaçları, hatalar, indirme ve uzlaştırma. Önizleme sunucunun maskelenmiş alanlarını kullanıyor. CSV özelliklerinin include ve map hedefleri sunucudan geliyor. Değişmiş girdiyi eski bir durum sorgusu tekrar onaylayamıyor. | Hatalı dosyada 3/3 satır hata tablosuna düştü ve Continue kilitlendi. Geçerli dosyada 2/2 satır kabul edildi ve gerçek çalıştırma onayı açıldı. Run Migration çalıştırılmadı. 390 px genişlikte adımlar iki satıra yerleşti. |
| 5 · Teslimatlar | `status=failures` failed, dead ve cancelled durumlarını, `channel=in_app_webhook` iki kanalı kapsıyor. UI, HTTP ve SQL aynı filtreleri kabul ediyor. Yeniden deneme sınıfı ve operatör izni ayrı. | 520 px panelde maskeli istek ve sağlayıcı yanıtı ayrı. 390 px genişlikte HTTP kodu ve kanal satırın içinde. Boş gerekçe ile iptal düğmesi devre dışı. Gerçek yeniden gönderim veya iptal yapılmadı. |
| 6 · Yönetişim | Owner ve Admin sabit, Growth ve Analyst düzenlenebilir. Rol matrisi, davetler, son aktif sahip koruması, kayıtlı OIDC sağlayıcısı, limitler ve denetim görünümü ayrıldı. | Sekmeler 390 px genişlikte iki sırada. Rol izni düzenlenip API Keys seçildiğinde taslak kaybı uyarısı göründü. Channels & Limits düzenlenebilir sunucu değerlerini gösterdi. |

### Entegrasyonda düzeltilen durumlar

- Yönetişimde başarılı satırın sürümü güncellenirken başarısız satırın taslağı korunuyor. Çakışan satırların sunucu değerini almak açık seçim gerektiriyor. İşlem sürerken ikinci gönderim engelleniyor. Sekme bilgisi mevcut Inertia geçmiş durumuna ekleniyor. İzin önizlemesi yazma işlemlerini kapatıyor.
- İçe aktarma onayı tamamlanmamış çalıştırmayı ve örnekleme sınırına ulaşan işi engelliyor. Satır hataları için açık `allow_errors` kararı gerekiyor. Girilen tekrar önleme anahtarı gerçek işe ayrıldı. Ön doğrulama aynı anahtarı `dry-run:` ön ekiyle kullanıyor. Olay hedefleri yanlışlıkla Skip olarak gösterilmiyor. Karmaşık olay eşlemeleri YAML veya JSON düzenleyicisinde değiştiriliyor.
- Portal içindeki Sheet genişliği temel bileşenin yön seçicisi nedeniyle 384 px ile sınırlıydı. Aynı seçici kapsamı çağıran ekranda kullanıldı. Temel dosyalara müdahale edilmedi. Mobilde geniş tablolar için profil ve teslimat satırları özetlendi. İzin matrisinin bütün sütunları kart içinde yatay kaydırılarak görülebiliyor.

### Doğrulama kaydı

| Denetim | Sonuç |
| --- | --- |
| Rust, geçici PostgreSQL veritabanları ile `cargo test --workspace` | 212 başarılı. Kapsamda teslimat filtreleri ve sayfalama, zaman aralığı, yetki, limit sürümü, eşleme ve hata yolları var. |
| `cargo fmt --all -- --check` ve `cargo clippy --workspace --all-targets` | Biçim uygun. Clippy tamamlandı ve bu turda değiştirilmeyen modüllerde 14 uyarı verdi. Uyarıları hata yapan kip kullanılmadı. |
| Dashboard `npm run test:unit`, `npm run types:check`, `vp lint`, `npm run build` | 14 dosyada 137 test başarılı. Tür denetimi, lint ve üretim derlemesi geçti. |
| Orca tarayıcısı | 1440×1024, 1280×800, 1024×768 ve 390×844. Her ana görünümde belge genişliği pencere genişliğini aşmadı. Ekran görüntüleri ve etkileşimler sentetik verilerle kontrol edildi. Galerideki 48 görüntü tarayıcıda açıldı. |

### Sınırlar

Bu kontroller piksel eşitliği garantisi vermiyor. Stitch'in örnek verisi ile çalışan uygulamadaki içerik farklı. Masaüstü örneklerinin mobil karşılığı için okunabilirlik ve eylemlere erişim esas alındı. Yolculuk grafiği dar alanda sığdırıldığında metin küçülüyor. Yakınlaştırma ve düğüm paneli ayrıntıya erişim sağlıyor.

Gerçek sağlayıcılara gönderim, gerçek kullanıcı silme, MFA cihaz kaydı ve OIDC oturum açma yapılmadı. Tüm rol kombinasyonları, çok sekmeli çakışmalar ve tarayıcının ileri/geri geçmişi canlı olarak denenmedi. Kısmi kayıt ve çakışma davranışı birim testleriyle kontrol edildi. Ayrı bir bakım işi olarak `JourneyDetail.tsx` ile `import-create-dialog.tsx` büyük sayfa bileşenleri olmaya devam ediyor.
