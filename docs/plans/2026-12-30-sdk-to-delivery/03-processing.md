# 3 · Kalıcı kayıttan iş sonucuna

[Ana plan](README.md) · [Kabul ve depolama](02-ingestion.md) · [Hata ve kapasite matrisi](04-verification.md)

## C01 — PostgreSQL iş kuyrukları ve tüketim kapasitesi

[Uygulama](../../../apps/openengage/src/app.rs) altı alanı bir saniyelik aralıklarla çağırıyor. Başarılı son worker geçişi readiness için yararlı olsa da gecikmiş işi kanıtlamaz. [Journey](../../../crates/engine/src/journeys/scheduling.rs) ve [segment](../../../crates/engine/src/segments/reconcile.rs) geçiş başına 100 sinyal ve 100 dirty kullanıcı, [delivery](../../../crates/engine/src/delivery/recovery.rs) ve [connector](../../../crates/engine/src/connectors/worker.rs) en fazla 20’şer job alıyor. Bu sayılar birer kod sınırı. Gerçek tüketim hızını iş süresi, eşzamanlı süreçler, aynı kullanıcıya düşen değişiklikler ve sağlayıcı gecikmesi belirler.

### Tüketim modeli

1. Mevcut kalıcı tabloları koru. `journey_signals`, `segment_dirty_users`, `delivery.jobs`, gönderim ve connector defterlerinin hangi işi temsil ettiğini belgeleyip eksik atomik yazmaları kapat. Aynı olayın tam gövdesini ikinci bir genel outbox’a koşulsuz kopyalama. Referans kullanılan yerde tüketici tamamlanmadan kaynak satırın silinemeyeceğini ispatla.
2. Her kuyruk için `ready → leased → complete / retry_at / dead / uncertain` durumlarını mevcut gerçek durumlarla eşleştir. Claim kısa transaction’da [FOR UPDATE SKIP LOCKED](https://www.postgresql.org/docs/18/sql-select.html) ile yapılır. Sonuç kaydı lease ID ve sürümünü doğrular. Etkilenen satır 0 ise eski sahip başarı ilan edemez. Job → iş etkisi → tamamlandı arasındaki her crash noktasında ya tek transaction ya da aynı benzersiz iş anahtarı kullanılır.
3. Mevcut saniyelik çağrıyı kontrollü tüketim döngüsüne dönüştür. İş oldukça zaman, bağlantı, byte ve paralellik bütçesi dahilinde yeni sayfa al. Boşta jitter’lı bekle. İsteğe bağlı LISTEN/NOTIFY yalnızca erken uyandırır. Bildirim kaybolsa da periyodik sorgu işleri bulur. Bir alan diğerlerini aç bırakamaz.
4. Süreç başına claim sayısını anlık boş kapasite ve iş süresine bağla. Örneğin mevcut sinyal lease’i 30 sn. 100 kaydı seri işlerken ortalama 300 ms/iş son satır için çok az pay bırakır. Güvenli biçimde yenile veya küçük sayfa al. Uzun sağlayıcı çağrılarında DB transaction açık tutulmaz. Timeout bütçesi ve lease yenileme izlenir. Tek hatalı iş diğer hazır işleri kesmemeli.
5. Aynı kullanıcı/run için sıralama gereken geçişleri sahiplik veya sürüm koşuluyla seri hale getir. Farklı müşterileri paralel işle. SQL’de seçilen sıra ve `UPDATE … RETURNING` satır sırasının aynı olacağını varsayma. Worker’lar arası geliş sırası, müşteri olay zamanı ve commit sırası farklıdır. Geç gelen olay için hangi kuralın çalışacağı testte açık olmalı.
6. Yeni deployment rolleri önerisi `all`, `api` ve `worker`. Başlangıç değeri `all`. Her rol için readiness yalnızca yükümlü olduğu işleri inceler. Ayrı çalışan worker’ların heartbeat ve backlog bilgisi DB üzerinden görünür. Kapanışta önce yeni claim’i kes, yürüyen işleri süre sınırı içinde bitir, süre dolanları lease ile geri alınabilir bırak. Belirsiz dış çağrıyı otomatik gönderime döndürme.
7. Yoğunlukta izin ve silme işleri, zamanı gelmiş işlemler ve normal olay tüketimi için bağımsız minimum pay. Toplu export ve geçmiş import için kalan kapasite. Öncelik sürekli gelen yüksek yükte düşük önceliği sonsuza kadar ertelememeli. Her sınıf için en eski hazır iş yaşını ölç.

### Backlog hesabı

`Birikim = max(0, giriş − çıkış) × süre`. `Toparlanma = birikim / (çıkış − normal giriş)` yalnızca çıkış normal girişten büyükse sonludur. Hesap her kuyruk için kendi biriminde yapılır.

Örnek olarak 60 sn boyunca 10.000 sinyal/sn gelir ve tüketim 4.000/sn ise 360.000 iş birikir. Trafik 1.000/sn’ye dönerse aynı kapasite 120 sn’de yetişir. Bu örnekte 60 sn toparlanma hedefi sağlanmaz. Tüketim hızı sabitse en az 5.500/sn gerekir. Tekil profil sayısı ve gerçek sinyal/olay oranıyla hesabı yeniden yap.

## C02 — Segment bağımlılıkları ve zaman

1. Kural yayınlanırken normalize edilmiş ağaçtan bağımlılık çıkar. Event tipi, aynı olay üzerinde property yolları, attribute yolu, kanal/amaç, cihaz durumu, kimlik bağlantısı ve zaman koşulunu kural sürümüne bağla. Bir kuraldan bağımlılık çıkarılamadığında tam değerlendirme yap. Taslaklar aktif kuralları etkilemez.
2. Önerilen `segments.rule_dependencies` içinde segment, sürüm, bağımlılık türü ve anahtar için benzersizlik. Ters sorgu için tür + anahtar + aktif sürüm desteği. Yayın, bağımlılık değişimi ve yeniden hesaplama işi aynı transaction içinde. Eski worker sürümü yeni kuralı değerlendiremiyorsa yayın durur.
3. Değişen anahtarlara göre dirty hedeflerini birleştir. [Dirty ve epoch](../../../crates/storage/src/segments/dirty.rs) semantiğinde boş hedef listesi tüm segmentler demek. Hiçbir eşleşme yok ile tüm kurallar anlamını ayır. `all` her dar listeden üstün. İki güncelleme yarıştığında hedef kaybı olmaz. Kimlik merge/erasure ve geçersiz önbellek tam değerlendirmeye döner.
4. [Evaluation](../../../crates/storage/src/segments/evaluation.rs) içindeki aynı olaya bağlı filtreleri farklı olaylardan birleştirme. JSON sayı ile metni, eksik ile null değerini ayır. Merge geçmişini, negatif koşulları, `OR` dallarını ve eski değerin değişmesini koru. Static snapshot ve dinamik üyeliğin provenance kayıtlarını ayrı tut.
5. `segments.next_evaluation` önerisi. Kullanıcı, segment, kural sürümü, en erken değişim zamanı ve generation. Zaman penceresinden çıkacak olay, yokluk eşiği ve gelecekteki izinli timestamp için sonraki sınırı hesapla. Birden çok eşikte önce en yakını çalıştır, değerlendirmeden sonra sıradakini kur. Yeni olayla eski timer yarışırsa generation kontrolü yap. Üyelik ile yeni zaman kaydı atomik olsun.
6. Mevcut 50 profil/geçiş rotasyonu bir milyon profilde en az 20 bin geçiş gerektirir. Yaklaşık 5 saat 33 dakika, saniyede bir geçiş varsayımıyla. Rotasyonu kaçırılan zamanlayıcıları onaran bir tarama olarak tut. Ana süre garantisini indeksli due işleri taşısın. Zamanlama tablosunun profiller × segmentler kadar büyümesini önlemek için yalnızca gerçek sınırı olanları yaz, ortak sınırları birleştirmeyi ölç.
7. **Geçiş.** Aynı snapshot ve sabit saatle yeni hedeflemeyi tam hesapla karşılaştır. Gölge işlem membership, journey veya connector üretmez. Eksik eşleşme, yanlış giriş/çıkış veya çift tetik varsa özelliği kapat, sürümü düşürmeden tam değerlendirmeye dön. Tamir geçişi daha önce gönderilen iş etkisini tekrarlayamaz.

## C03 — Journey, sağlayıcı ve tek mantıksal gönderim

### Sinyal maliyeti

- Yayınlanmış entry, exit, hedef, bekleyen olay ve çalışan eski journey sürümlerine göre ilgililik indeksi oluştur. Subscription değişimiyle aynı anda gelen olayı kapsayan versiyon sınırını tanımla. Sadece aktif girişlere bakmak bekleyen bir kullanıcıyı kaçırabilir. Şüphede sinyal oluştur. Başlangıçta gölge olarak “atlanabilirdi” say.
- [Sinyal kuyruğunda](../../../crates/storage/src/journeys/signals.rs) geçici DB hatasını kalıcı kural reddinden ayır. Deneme, sonraki çalışma, hata sınıfı ve görünür terminal sebebi sakla. Geçersiz lease altında geçiş yayımlama. Sinyal tekrarında aynı journey sürümü ve enrollment anahtarı tek run üretir. Reentry kuralları ve sonraki gerçek giriş korunur.
- Fan-out’ta tüm hedefler ve bekleyenler tek sınırsız transaction’a girmez. Kararlı sayfalama, hedef bazında tekillik ve checkpoint ile devam et. Giriş, bekleme, timeout, iptal ve hedefe ulaşmanın yarıştığı vakalar için durum geçiş tablosu üret.

### Sağlayıcı sınırı

| Kanıt | Eylem |
|---|---|
| Henüz dış çağrı başlamadı, lease kaybedildi | Yeni sahip politika kontrolünden geçerek devam eder. |
| Gönderim kaydı ayrıldı, çağrı başlamış olabilir | Aynı logical ID ile sağlayıcı durum sorgusu veya güvenli idempotency varsa kullan. Kanıt yoksa belirsiz kuyruğa al. |
| Sağlayıcı isteği kabul etti | Provider ID ve kanal sonucunu kalıcılaştır. Kabul edilen işi otomatik replay etme. |
| 429 veya belgelenmiş güvenli geçici ret | Bekleme sonrası tekrar izin, suppression, quiet hours ve hedef kontrolü. Kişi frekansını ikinci kez harcama. |
| Kalıcı ret, bounce veya geçersiz token | İşlemi sonuçlandır. Kanal politikasına göre ilgili hedefi durdur. |
| İmzalı webhook iki kez veya ters sırada geldi | Alımı kalıcı yazdıktan sonra ACK. Provider event ID’siyle tekilleştir. Durum geçiş tablosuna göre sonucu uygula. |

[Dispatch](../../../crates/engine/src/delivery/dispatch.rs) üzerindeki e-posta/SMS son kontrolünü push, in-app ve ilgili partner işlemlerinde kanalın kendi politikasına uyarla. Claim ile provider çağrısı arasında opt-out, silme ve adres değişimine karşı yeniden doğrula. Kontrol sonrasında zaten başlamış dış isteğin geri alınamayabileceğini raporla. Sağlayıcı hızını fiziksel girişimlerle, müşteri baskısını tek logical send ile say. Kanal kilidi beklemesi, sağlayıcı timeout’u ve fiziksel deneme oranını ayrı ölç.

[Push adaptörleri](../../../crates/connectors/src/push.rs) için mevcut varsayılan endpoint ve gövdeyi [FCM HTTP v1](https://firebase.google.com/docs/cloud-messaging/send/v1-api) ve [APNs sağlayıcı sözleşmesi](https://developer.apple.com/documentation/usernotifications/sending-notification-requests-to-apns) ile doğrula. Doğrudan sağlayıcı ile özel proxy ayarlarını ayır. Token türü, yetki yenileme, uygulama kimliği, ortam ve geçersiz token testleri gerekir. Çok cihazlı push’ta tek başarıdan sonra kısmi hata tüm cihazlara tekrar göndermemeli. Her hedefin ayrı kanıtı olmalı.

**Kabul.** Sahte sağlayıcı isteği kabul edip cevabı düşürür. Worker ölür. Yeniden açıldıktan sonra sağlayıcı idempotency desteği yoksa kör ikinci çağrı çıkmaz. Operatör ilişkilendirilmiş isteği, durumu ve güvenli çözüm seçeneklerini görebilir. Test aynı anda 64 worker, izin iptali ve geç webhook ile tekrar edilir.

## C04 — Veri paylaşımı ve analitik

### Kimin hangi veriyi alacağını sınırla

1. Her hedef için bağlantı sahibi, amaç, olay ve alan izin listesi, saklama politikası, credential kapsamı ve silme kabiliyetini tanımla. Önizleme sentetik veriyle çalışır. Yeni alanlar varsayılan olarak dışarı çıkmaz. Kaynakta engellenen entegrasyon replay veya hedef düzenleme ile canlanamaz.
2. Kabul transaction’ında uygun akış sürümüne bağlı kalıcı iş üret. Olay aktarımı için kaynak olay + mantıksal hedef + işlem anahtarını kullan. İzleyici senkronizasyonunda üyelik dönemi ve yönü de ekle. Aynı üyelikten çıkıp yeniden girme meşru yeni işlemdir. Mapping sürümü kanıt olarak saklanır. Mapping düzenlemek daha önce gönderilen olayı ikinci kez göndermemeli.
3. Dış çağrı öncesi güncel izin, iptal, silme, bağlantı ve hedef politikasını yeniden kontrol et. İzin daralması eski sözleşmeye üstün gelir. Asgari payload’ı gönder, yanıt ve hataları redakte et. Kısmi başarıda yalnızca başarısız veya sonucu bilinmeyen öğeleri ayır. Sağlayıcıya özgü idempotency ve sorgulama kuralları C03 ile ortaktır.
4. Uzak kitlede en son doğrulanmış üyelik ile güncel istenen durumu karşılaştır. Eski ekleme mesajı daha yeni çıkarma isteğini geçersiz kılamaz. Gecikmiş bir ekleme başarılı olursa yeniden çıkar. Normal senkronizasyon durduğunda dahi izin iptaline ait çıkarma işini görünür tut. Bağlantı bilgisi yoksa operatöre işlem gerektiren kayıt aç. İptal sonrası yeni pazarlama aktarımı yapılmaz.
5. Silme için gerekli uzaktaki hedef referansını yerel eşlemeyi yok etmeden önce yetkili, minimum kapsamlı temizlik işine aktar. Eşlemenin imha süresi, başarısızlık ve sağlayıcının silmeyi desteklememesi raporlanır. İş oluşturmayı uzaktan silme onayı sayma.
6. Backfill başlangıç/bitiş sınırı, kaynak sürümü, hedef, etkilenecek kişi ve byte tahmini, durdurma ve checkpoint içerir. Varsayılan mod dış gönderim, journey girişi ve kampanya tetiklemez. Canlı işler önceliklidir. Snapshot parent bildirimde kalır, istek KPI’ları yalnızca sağlayıcıya giden çocukları sayar.

**Kabul.** Aynı kullanıcıya iki eşzamanlı snapshot, canlı değişim, izin iptali ve geç yanıt uygula. Sahte hedefin nihai üyeliği izinli kaynakla eşleşmeli. Yetkisiz alan sayısı sıfır olmalı. Bir milyon kayıtlık backfill’i yarıda durdurup sürdürürken canlı kabul ve kuyruk hedefleri korunmalı.

### Sorgu maliyetini yazma hızından ayır

- Önce [dashboard](../../../crates/storage/src/dashboard.rs) ve sorgu ekranlarında SQL süresi, okunan blok, geçici dosya, dönen satır ve iptal oranını ölç. Overview sayfalarına küresel tam sayım ekleme. Yönetimde kesin toplamın zamanını göster. Profil dizininde önce sayfayı seç, sonra gereken sayaçları topluca oku. Olay ve üye listelerinde sabit sıralama + benzersiz bağlayıcı + cursor kullan. İzin veya filtre değişirse cursor geçersiz olur.
- Tekrarlanan pahalı metrikler için UTC saat, kaynak, olay türü ve metrik sürümüyle sınırlı özet tablosu dene. Kullanıcı girdili tüm JSON boyutlarını indeksleme. Olay zamanı ile kabul zamanını ayrı tut. [Mevcut seri testlerini](../../../apps/openengage/tests/dashboard_parity.rs) kesirli saniye, yarı açık aralık, boş bucket, yerel gün sınırı ve yaz saati vakalarıyla genişlet.
- İlk algoritma değişen saatleri sürümlü olarak işaretler. Her event için aynı sıcak sayaç satırına yazmanın kilit maliyetini paket başına veya bölünmüş işaretlemeyle karşılaştır. Worker ilgili saati kanonik kaynaktan tekrar hesaplar. Hesap sırasında yeni olay geldiyse saat tekrar işlenir. Commit sırasını varsayan tek bir en büyük ID checkpoint’i kullanma. Yeniden çalıştırma ikinci kez toplamaz.
- Kısmi ilk ve son saatleri ham kayıttan, tamamlanan iç saatleri güncel özetlerden al. Saatlik benzersiz kişi sayılarını gün için toplama. Tam benzersiz sayım için ayrı kaynak sorgusu veya doğrulanmış tekil kişi kümesi gerekir. Yaklaşık sayı ancak açık etiket, hata ölçümü ve ürün onayıyla sunulur. Farklı para birimlerini toplama.
- Geç olay, profil birleşimi, iade ve silmede etkilenen dilimleri belirle. Kaynak silinmeden önce yeniden hesaplanacak anahtarları kaydet. Ham veri ömrü sonrası hangi özetlerin korunabileceğini ayrıca tanımla. Tamir edilemeyen sonucu eksik olarak göster. Özetlerin watermark’ını, hesap sürümünü ve son hatasını UI’da yayımla.
- Ağır analiz ve dışa aktarım ayrı eşzamanlılık, statement timeout, satır ve byte bütçesiyle çalışır. Sınır aşımında kullanıcıya aralığı daraltma veya asenkron rapor seçeneği ver. Yetkiyi indirme anında yeniden denetle. Geçici çıktıların kendi silme süresi olsun.

**Kabul.** Ham referansla 1 saat, 7 gün, 30 gün ve özel aralıklarda tam sayı ve para tutarı farkı sıfır. Aynı kişiyi iki saatte sayan örnek zorunlu. Worker yeniden başlatma, geç veri ve silme sonrası aynı sonucu al. Analitik yavaşladığında gönderim ve kabul bütçelerini bağımsız izle.

## C05 — Kurulum ve günlük işletim

1. [Mevcut PostgreSQL ile kurulum](../../run-existing-postgres.md) üzerinden temiz bir kullanıcı deneyi yap. Bağlantı ve TLS, gerekli DDL izinleri, sürüm, boş disk görünürlüğü, saat, bağımsız sırlar, migration durumu, pool bütçesi ve worker heartbeat’i kontrol et. Yönetilen PostgreSQL’de erişilemeyen ölçümü “bilinmiyor” olarak göster. Örnek owner şifresi veya otomatik dış bağlantı oluşturma.
2. Kurulum sihirbazında kaynak aç → platform seç → izin modelini kur → dar kapsamlı key üret → sentetik olay gönder → kalıcı kaydı gör → segmenti doğrula → test gönderimini incele. Test kaynağı gerçek kimlik, kitle, üretim analitiği, aktif kampanya ve connector’lardan yalıtılır. İlk denemede sağlayıcı hesabı gerektirmeyen yerel test hedefi kullan. Backend özel anahtarını tarayıcı örneğine koyma.
3. Olay inceleyicisinde yetkili operatör kaynak + kimlik ile arar. Kabul zamanı, tekrar, redaksiyon, segment sürümü, journey kararı, suppression ve son sağlayıcı kanıtı tek çizgide gösterilir. İstemciden telemetri gelmediyse cihazdaki kuyruk bilinmiyor. Kayıt yoksa saklama süresinin dolmuş olabileceğini açıkla. Replay erişimini ayrı yetki ve denetime bağla.
4. Sağlık ekranında en eski bekleyen iş, son ilerleme, oranlar, kalan depolama günü, son başarılı bakım, default partition, WAL ve dış sağlayıcı hatalarını göster. Her alarmın güvenli eylemi ve doğrulama adımı bulunur. Destek paketi sır, payload, ham kullanıcı kimliği ve tam URL içermez. Harici telemetri varsayılan kapalı.
5. Temiz kurulumun yanı sıra eski veritabanı, eksik yetki, yanlış origin, kota dolumu, çevrimdışı worker ve sağlayıcısız kurulumla kullanılabilirlik deneyi yap. Hedef hazır PostgreSQL bağlantısından ilk segmente 15 dakika, ilk doğrulanmış sentetik akışa 30 dakika. Hangi adımda yardım gerektiğini kaydet.
