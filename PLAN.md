# SE 4458 – Assignment 3: Serverless Order Processing — Uygulama Planı

> **Note for readers / Okuyucu için not:** This is the internal working plan and phase log (in Turkish), kept to show
> how the project was built. It is **not** the project documentation: where it differs from the code or the
> [README](README.md) (e.g. assumption numbers A1–A15 here vs A1–A19 in the README, `cleanup.sh` → `scripts/cleanup.py`,
> the removed `run_workflow.py`), the README and the code are authoritative.
> Bu dosya iç çalışma planı ve faz kaydıdır; güncel ve geçerli belge README'dir.

> Bu doküman projenin tek referansıdır. Her faz, adımları ve "bitti" kriteri ile tanımlıdır.
> Kararlar değişirse önce bu dosya güncellenir, sonra kod.

---

## 0. Kesinleşen Kararlar

| Konu | Karar | Kısa gerekçe |
|---|---|---|
| Dil / runtime | Python 3.13, arm64 | boto3 hazır, `Decimal` ile para hesabı, lokal Python 3.13 ile aynı |
| Altyapı | AWS SAM (`template.yaml`) | Tek komutla kur/sil, tekrarlanabilir, ASL JSON ayrı dosyada |
| Veritabanı | DynamoDB (on-demand) | Bağlantı havuzu yok, koşullu yazma + transaction, Lambda ölçeğiyle uyumlu |
| Workflow tipi | Standard (ikisi de) | Exactly-once, ödeme yan etkisi, görsel execution geçmişi, 5 dk sınırı yok |
| Region | **eu-north-1** (Stockholm) — hesabın home region'ı, doğrulandı | Hesap AWS'nin yeni "project" deneyiminde: home region dışındaki bölgesel servisler engelli |
| Hesap tipi | Yeni AWS deneyimi, Free plan ($100 kredi, 120 gün) | Root kullanıcı yok, kimlik AWS Builder ID; CLI erişimi `aws login` ile (access key yok) |
| Stok modeli | **Rezervasyon:** reserve → ödeme → commit, başarısızsa release | Yoğunlukta gereksiz ödeme/iade yok; gerçek stok yalnızca başarılı siparişte düşer |
| Reddedilen sipariş | `Fail` state (`OrderRejected`) | Konsolda net "başarısız execution" |
| Duplicate | `Succeed` state (`DuplicateIgnored`) | Hata değil, beklenen davranış |
| Sorgu dili (ASL) | JSONPath (yalnızca toplu kontrol Choice'unda JSONata, bkz. §5.3) | Ders materyaliyle uyumlu, yaygın |
| Log saklama | 30 gün (template parametresi `LogRetentionDays`) | Geliştirme, test, video ve teslim sürecini kapsar; kalıcı kayıt DB + SFN geçmişinde |
| Scheduler | Varsayılan **DISABLED**, demo için açılır | Maliyet güvenliği |

---

## 1. Mimari

```
 [Kullanıcı / test script]
        │ aws s3 cp order.json s3://se4458-orders-<acct>/incoming/
        ▼
 S3: se4458-orders-<acct>          (EventBridge bildirimleri açık)
        │ "Object Created"
        ▼
 EventBridge Rule: OrderFileUploadedRule
   filtre: bucket = orders bucket  AND  key wildcard "incoming/*.json"
   InputTransformer → {"source": {bucket, key, eventId, eventTime}}
   hedef retry policy + DLQ (SQS) [opsiyonel, Faz 4]
        │ states:StartExecution
        ▼
 Step Functions (STANDARD): OrderProcessingWorkflow ──► 13 Lambda ──► DynamoDB
                                                                     Customers / Products /
                                                                     Orders (+GSI) / Payments
 EventBridge Scheduler: ReportSchedule  rate(5 minutes) [demo]
        │ input {scheduledTime, windowMinutes}
        ▼
 Step Functions (STANDARD): ReportingWorkflow ──► generate-report Lambda ──► DynamoDB (GSI Query)
                                             └─► S3 PutObject (SDK entegrasyonu)
                                                  se4458-reports-<acct>/reports/YYYY/MM/DD/report-<ts>.json

 Gözlem: CloudWatch Logs (SFN ALL + Lambda JSON log), CloudWatch Dashboard
```

**Özyinelemeli tetiklenmeyi önleme (3 katman):**
1. Raporlar ayrı bucket'a yazılır.
2. Kural yalnızca `incoming/` + `.json` eşleşmesini dinler.
3. Hiçbir workflow/Lambda `incoming/` altına yazmaz.

---

## 2. AWS Kaynakları (hepsi `template.yaml` içinde)

| Kaynak | Ad (örnek) |
|---|---|
| Stack | `se4458-order-processing` |
| S3 | `se4458-orders-${AccountId}`, `se4458-reports-${AccountId}` (versioning kapalı) |
| DynamoDB | `se4458-Customers`, `se4458-Products`, `se4458-Orders` (+ `ProcessedDateIndex`), `se4458-Payments` |
| Lambda Layer | `se4458-shared` (db yardımcıları, hata sınıfları, Decimal JSON encoder, logger) |
| Lambda ×14 | bkz. §4 |
| State machine ×2 | `OrderProcessingWorkflow`, `ReportingWorkflow` |
| EventBridge Rule | `OrderFileUploadedRule` |
| Scheduler | `ReportSchedule` |
| IAM rolleri | Lambda başına least-privilege (SAM policy template), SFN rolleri, EventBridge→SFN, Scheduler→SFN |
| Log grupları | SFN + her Lambda, retention 30 gün |
| CloudWatch Dashboard | `se4458-orders` |
| (Ops.) SQS DLQ | `se4458-eventbridge-dlq` |

Template parametreleri: `ScheduleState` (DISABLED/ENABLED), `ScheduleExpression`, `ReportWindowMinutes`, `LogRetentionDays`.

---

## 3. Veri Modeli (DynamoDB)

### 3.1 Customers — PK `customerId`
| Alan | Tip | Not |
|---|---|---|
| customerId | S | `CUST-101` |
| name | S | |
| email | S | simüle bildirim için |
| status | S | `ACTIVE` \| `BLOCKED` (eligibility) |

### 3.2 Products — PK `productId`
| Alan | Tip | Not |
|---|---|---|
| productId, name | S | |
| unitPrice | N | güncel fiyat |
| onHandQuantity | N | fiziksel stok — **yalnızca commit'te düşer** |
| availableQuantity | N | satılabilir stok (= onHand − reserved) |
| reservedQuantity | N | ödemesi süren siparişlerin tuttuğu |
| updatedAt | S | |

> **Neden üç alan?** DynamoDB koşul ifadelerinde aritmetik yok (`available - reserved >= q` yazılamaz).
> Bu yüzden satılabilir stok ayrı tutulur ve koşul tek alan üzerinde kurulur: `availableQuantity >= :q`.
> Değişmez kural: `onHand = available + reserved`.

| İşlem | Products güncellemesi | Koşul |
|---|---|---|
| Reserve | `available -= q`, `reserved += q` | `available >= q` |
| Release | `available += q`, `reserved -= q` | `reserved >= q` |
| Commit | `reserved -= q`, `onHand -= q` | `reserved >= q` |

### 3.3 Orders — PK `orderId`
| Alan | Not |
|---|---|
| orderId, customerId, paymentMethod, deliveryType | sipariş dosyasından |
| status | `PROCESSING` → `CONFIRMED` \| `REJECTED` |
| rejectionReason, failedStep | ret sebebi ve hangi adımda |
| items[] | `{productId, name, quantity, unitPrice, lineTotal}` — **fiyat snapshot'ı (T10)** |
| subtotal, discount, deliveryCharge, totalAmount | |
| reservationStatus | `RESERVED` → `COMMITTED` \| `RELEASED` (idempotency durum makinesi) |
| paymentId, paymentStatus, refundStatus | |
| notificationStatus, notificationMessage | `SENT` \| `FAILED` |
| sourceBucket, sourceKey, executionArn | izlenebilirlik |
| createdAt, processedAt (ISO-8601 UTC) | |
| processedDate (`YYYY-MM-DD`, UTC) | yalnızca final durumda yazılır → **sparse GSI** |

**GSI `ProcessedDateIndex`:** PK `processedDate`, SK `processedAt`, projection ALL.
PROCESSING siparişlerde `processedDate` olmadığı için index'e girmezler → rapor yalnızca sonuçlanmış siparişleri görür.

### 3.4 Payments — PK `orderId` (idempotency anahtarı)
`paymentId, status (SUCCEEDED|DECLINED|REFUNDED), amount, method, attempts, createdAt, refundedAt`

### 3.5 Para birimi ve sayılar
- Tüm hesaplar `Decimal`, 2 hane, `ROUND_HALF_UP`; para birimi USD.
- Lambda çıktılarında Decimal → JSON number (layer'daki encoder).

---

## 4. Lambda Fonksiyonları (14)

Ortak: Python 3.13, arm64, 256 MB, timeout 10 sn, yapılandırılmış JSON log (`orderId`, `step`, `executionArn`).

| # | Lambda | Girdi | Çıktı | Fırlattığı hatalar |
|---|---|---|---|---|
| 1 | `load-order` | `source.bucket/key` | `order` (ham JSON) | `InvalidOrderFileError` (parse edilemedi / boş / >256KB) |
| 2 | `validate-order` | `order` | `{valid, errors[]}` | – |
| 3 | `register-order` | `order`, `source`, `executionArn` | `{isDuplicate, existingStatus}` | – (koşullu put; ConditionalCheckFailed → duplicate) |
| 4 | `check-customer` | `customerId` | `{customerId, name, email, eligible, reason}` | – |
| 5 | `check-product` (Map içinde) | `{productId, quantity}` | `{productId, name, unitPrice, requestedQuantity, availableQuantity, available, reason}` | – |
| 6 | `calculate-total` | `checks.items`, `deliveryType` | `pricing{items[], subtotal, discount, deliveryCharge, totalAmount}` | – |
| 7 | `reserve-inventory` | `orderId`, `pricing.items` | `{reservationStatus: RESERVED}` | `OutOfStockError`, `TransactionConflictError` |
| 8 | `process-payment` | `orderId`, `totalAmount`, `paymentMethod`, `simulation`, `retryCount` | `{paymentId, status}` | `TransientPaymentError`, `PaymentDeclinedError` |
| 9 | `release-inventory` | `orderId`, `pricing.items` | `{reservationStatus: RELEASED}` | `TransactionConflictError` |
| 10 | `commit-order` | tüm state | `{status: CONFIRMED}` | `TransactionConflictError` |
| 11 | `refund-payment` | `orderId` | `{refundStatus: REFUNDED}` | – |
| 12 | `reject-order` | `order`/`source`, `rejection` | `{status: REJECTED}` | – |
| 13 | `send-notification` | `orderId`, `customer`, `outcome`, `simulation` | `{notificationStatus: SENT}` | `NotificationError` |
| 14 | `generate-report` | `scheduledTime`, `windowMinutes` | `{report, orderCount, s3Key}` | – |

### 4.1 Idempotency (her yan etkili adım kendi başına güvenli)
- **register-order:** `PutItem` + `attribute_not_exists(orderId)`.
- **reserve-inventory:** `TransactWriteItems` = [Orders: `SET reservationStatus=RESERVED` koşul `attribute_not_exists(reservationStatus)`] + [her ürün için §3.2 Reserve].
  - Orders koşulu tutmazsa ve mevcut değer RESERVED ise → zaten yapılmış, başarı say (Lambda retry senaryosu).
  - Ürün koşulu tutmazsa → `OutOfStockError`.
  - İptal sebebi `TransactionConflict` ise → `TransactionConflictError` (retry).
- **process-payment:** Payments `PutItem` + `attribute_not_exists(orderId)`. Kayıt zaten `SUCCEEDED` ise aynı `paymentId` döner, tekrar tahsilat yok.
- **commit-order:** tek transaction = Orders (`reservationStatus` RESERVED→COMMITTED, `status=CONFIRMED`, fiyatlar, `processedAt/Date`; koşul `reservationStatus = RESERVED`) + her ürün §3.2 Commit.
- **release-inventory:** Orders `RESERVED→RELEASED` koşullu + ürünler §3.2 Release. Zaten RELEASED ise başarı.
- **refund-payment:** Payments `SUCCEEDED→REFUNDED` koşullu; zaten REFUNDED ise başarı.
- **reject-order:** koşul `attribute_not_exists(orderId) OR status = PROCESSING` → sonuçlanmış bir sipariş asla ezilmez.

### 4.2 Test simülasyon kancası (sipariş JSON'unda opsiyonel)
```json
"simulation": { "payment": "TRANSIENT_FAILURE" | "PERMANENT_FAILURE", "notification": "FAILURE" }
```
- `TRANSIENT_FAILURE`: `retryCount < 2` ise `TransientPaymentError`, 3. denemede başarı. `retryCount` değeri `$$.State.RetryCount` ile Lambda'ya geçirilir, deterministik.
- `PERMANENT_FAILURE`: `PaymentDeclinedError`.
- `notification: FAILURE`: her denemede `NotificationError`.

---

## 5. Order Processing Workflow (ASL)

### 5.1 Akış

```
LoadOrder ───────────── Catch InvalidOrderFileError ──► SetInvalidFile ──────────────┐
ValidateOrder                                                                         │
◇ IsOrderValid? ─── false ──► SetInvalidOrder ────────────────────────────────────────┤
RegisterOrder                                                                         │
◇ IsDuplicate? ─── true ──► DuplicateIgnored (Succeed)                                │
RunChecks (PARALLEL) ─── Catch States.ALL ──► SetSystemError ─────────────────────────┤
   ├─ CheckCustomer                                                                   │
   └─ CheckItems (MAP, items, MaxConcurrency 10) → CheckProduct                       │
◇ CanFulfill? ─ customer not eligible ──► SetCustomerRejected ────────────────────────┤
              ─ any item unavailable  ──► SetItemsUnavailable ────────────────────────┤
CalculateTotal                                                                        │
ReserveInventory ─── Catch OutOfStockError ──► SetOutOfStock ─────────────────────────┤
ProcessPayment  [Retry TransientPaymentError ×3]                                      │
   └─ Catch (Declined / retry tükendi / ALL) ──► ReleaseInventory ──► SetPaymentFailed┤
CommitOrder ─── Catch States.ALL ──► RefundPayment ──► ReleaseInventory ──► SetSystemError
SendConfirmation [Retry NotificationError ×2]                                         │
   └─ Catch ──► MarkNotificationFailed (SDK dynamodb:updateItem)                      │
OrderConfirmed (Succeed)                                                              ▼
                                   RejectOrder → SendRejectionNotice (Catch: devam) → OrderRejected (Fail)

Telafi adımı başarısızsa (Refund/Release retry'ları tükendi) → CompensationFailed (Fail)
RejectOrder başarısızsa → PersistenceFailed (Fail)
```

### 5.2 State durumu (ResultPath düzeni)
```
$.source        EventBridge'den {bucket, key, eventId, eventTime}
$.order         load-order
$.validation    validate-order
$.registration  register-order
$.checks        {customer, items[]}   (Parallel ResultSelector)
$.pricing       calculate-total
$.reservation   reserve-inventory
$.payment       process-payment
$.commit        commit-order
$.error         Catch çıktısı {Error, Cause}
$.rejection     Set* Pass state'leri: {reason, failedStep}
```
`Set*` Pass state'leri her ret yolunda `reason` + `failedStep` yazar ve hepsi tek bir `RejectOrder`'a bağlanır. Konsol grafiğinde hangi yoldan ret geldiği görünür.
`OrderRejected` Fail state'i `ErrorPath: $.rejection.reason` ve `CausePath` ile dinamik hata kodu taşır.

### 5.3 Teknik notlar
- **CanFulfill Choice'u:** Map çıktısı bir dizi; "tüm kalemler mevcut mu" kontrolü JSONPath Choice ile yazılamıyor. Plan: bu tek Choice state'inde `QueryLanguage: JSONata` kullanmak: `$count($states.input.checks.items[available=false]) > 0`. Yedek plan: Pass + JSONPath filtre + `States.ArrayLength`. Faz 3'te doğrulanacak.
- **Ortak Retry bloğu (her Lambda Task'ı):** `Lambda.ServiceException`, `Lambda.AWSLambdaException`, `Lambda.SdkClientException`, `Lambda.TooManyRequestsException`. 2 sn, ×3, backoff 2, `JitterStrategy: FULL`.
- **Adıma özel Retry:**
  - `ProcessPayment`: `TransientPaymentError` 2 sn, MaxAttempts 3, backoff 2, jitter.
  - `Reserve`/`Commit`/`Release`: `TransactionConflictError` 1 sn, ×5, backoff 1.5, jitter.
  - `SendConfirmation`: `NotificationError` 1 sn, ×2.
- Task'larda `TimeoutSeconds` tanımlanır; `States.Timeout` beklenmeyen hata yoluna düşer.
- Çıktı boyutu limiti 256 KB → sipariş en fazla 20 kalem (doğrulama kuralı).

---

## 6. Reporting Workflow (ASL)

```
Scheduler input: {"scheduledTime": "<aws.scheduler.scheduled-time>", "windowMinutes": 5}
GenerateReport (Lambda)   → pencere [scheduledTime − windowMinutes, scheduledTime)
                            ProcessedDateIndex Query (pencere gün sınırını aşarsa 2 gün)
◇ HasOrders? ─ orderCount = 0 ─► MarkEmptyReport (Pass: note = "No orders processed in this period")
SaveReport  (arn:aws:states:::aws-sdk:s3:putObject, Body = States.JsonToString($.report))
ReportGenerated (Succeed)            Catch ALL → ReportFailed (Fail)
```

Rapor içeriği:
```json
{
  "reportId": "...", "generatedAt": "...", "periodStart": "...", "periodEnd": "...",
  "totalProcessedOrders": 0, "successfulOrders": 0, "rejectedOrders": 0,
  "totalRevenue": 0.00, "currency": "USD",
  "rejectionsByReason": { "CUSTOMER_BLOCKED": 0 }, "note": null
}
```
- **Demo:** `rate(5 minutes)` + 5 dk pencere → çakışma ve boşluk yok.
- **Production:** `cron(0 23 * * ? *)`, `Europe/Istanbul`, 1440 dk pencere.
- `totalProcessed = CONFIRMED + REJECTED`; duplicate ve PROCESSING sayılmaz. `revenue = Σ totalAmount (CONFIRMED)`, teslimat ücreti dahil.

---

## 7. Tetikleyici Konfigürasyonları (`config/` altına da kopyalanır)

**EventBridge rule pattern**
```json
{
  "source": ["aws.s3"],
  "detail-type": ["Object Created"],
  "detail": {
    "bucket": { "name": ["se4458-orders-<ACCOUNT_ID>"] },
    "object": { "key": [{ "wildcard": "incoming/*.json" }] }
  }
}
```
InputTransformer: `$.detail.bucket.name`, `$.detail.object.key`, `$.id`, `$.time` → `{"source": {...}}`.
`load-order` key'i her ihtimale karşı `unquote_plus` ile çözer. Dosya adlarında boşluk kullanmama kuralı.

**Scheduler:** `AWS::Scheduler::Schedule`, `FlexibleTimeWindow: OFF`, target = ReportingWorkflow ARN, `State: !Ref ScheduleState`.

---

## 8. İş Kuralları ve Varsayımlar (README "Business Assumptions and Design Decisions" kaynağı)

Her madde README'de şu formatla yazılır: **Senaryo → Karar → Gerekçe → Uygulamadaki karşılığı → Sınırlama.**

| # | Konu | Karar |
|---|---|---|
| A1 | Geçerli sipariş | `orderId` `^ORD-\d+$`; `customerId` dolu; 1–20 kalem; quantity 1–100 tamsayı; tekrar eden productId yok; paymentMethod ∈ {CREDIT_CARD, DEBIT_CARD, BANK_TRANSFER}; deliveryType ∈ {STANDARD, EXPRESS} |
| A2 | Bozuk / orderId'siz dosya | `INVALID-<dosya-adı>` ID'siyle REJECTED / INVALID_FORMAT kaydı |
| A3 | Bilinmeyen müşteri / ürün | REJECTED / CUSTOMER_NOT_FOUND, PRODUCT_NOT_FOUND |
| A4 | İndirim | Ürün ara toplamı **> $500** ise ara toplama %10 (500 dahil değil) |
| A5 | Teslimat | EXPRESS +$15 (indirimden sonra, indirime tabi değil); STANDARD $0 |
| A6 | Fiyat kilidi | Fiyat `CheckProduct` anında okunur ve siparişe snapshot olarak yazılır; sonraki fiyat değişiklikleri etkilemez |
| A7 | Stok zamanı | Rezervasyon modeli (§3.2); fiziksel stok yalnızca commit'te düşer |
| A8 | Eşzamanlı son ürün | DB'ye ilk ulaşan kazanır; diğeri ödemeye gelmeden OUT_OF_STOCK; katı FIFO garanti edilmez |
| A9 | Geçici / kalıcı ödeme hatası | Farklı exception sınıfları; geçici → 3 retry; tükenirse PAYMENT_UNAVAILABLE ile ret; kalıcı → PAYMENT_DECLINED |
| A10 | Ödeme sonrası hata | Commit tek transaction → stok ve CONFIRMED ayrışamaz; beklenmeyen hata → refund + release + ret; telafi de başarısızsa CompensationFailed (manuel müdahale) |
| A11 | Duplicate | Anahtar `orderId`, kalıcı olarak benzersiz; aynı ID ile yeniden gönderim (ilk sipariş reddedilmiş olsa bile) duplicate sayılır, yeni ID gerekir; S3→EventBridge'in "en az bir kez" teslimatı da bu yolla zararsız |
| A12 | Bildirim hatası | 2 retry; başarısızsa sipariş CONFIRMED kalır, `notificationStatus=FAILED`; ödeme tekrarlanmaz (akış geri dönmez). Ret bildirimi hatası yutulur |
| A13 | Rapor dönemi | §6; UTC tutulur; boş dönemde sıfırlı rapor + note |
| A14 | Takılı durumlar | Execution çökerse sipariş PROCESSING / rezervasyon RESERVED kalabilir → sınırlama; production'da süreli rezervasyon + temizleyici |
| A15 | Ödeme simülasyonu | `simulation` alanı test kancasıdır; production'da sağlayıcı yanıt kodlarından türetilir; authorize/capture önerilir |

---

## 9. Hata Yönetimi Matrisi (video ve README için)

| Hata | Nerede | Mekanizma | Sonuç |
|---|---|---|---|
| Bozuk JSON | LoadOrder | Catch | REJECTED / INVALID_FORMAT, Fail |
| Doğrulama hatası | IsOrderValid | Choice | REJECTED / INVALID_ORDER, Fail |
| Bloklu müşteri | CanFulfill | Choice | REJECTED / CUSTOMER_BLOCKED, Fail |
| Stok yetersiz (kontrol) | CanFulfill | Choice | REJECTED / INSUFFICIENT_STOCK, Fail |
| Stok yarışı kaybı | ReserveInventory | Catch | REJECTED / OUT_OF_STOCK, Fail |
| Transaction çakışması | Reserve/Commit/Release | Retry | Şeffaf kurtarma |
| Geçici ödeme hatası | ProcessPayment | Retry | Kurtarma → CONFIRMED |
| Kalıcı ödeme hatası | ProcessPayment | Catch → Release | REJECTED / PAYMENT_DECLINED, Fail |
| Commit beklenmeyen hata | CommitOrder | Catch → Refund → Release | REJECTED / SYSTEM_ERROR, Fail |
| Bildirim hatası | SendConfirmation | Retry → Catch | CONFIRMED, notification FAILED, Succeed |
| Duplicate | IsDuplicate | Choice | DuplicateIgnored, Succeed |
| Lambda throttle | Tüm Task'lar | Ortak Retry + jitter | Şeffaf kurtarma |

---

## 10. Seed Verisi ve Test Senaryoları

**Seed** (`db/seed/*.json`, `scripts/seed_db.py`, `scripts/reset_db.py`)

| Müşteri | Durum |
|---|---|
| CUST-101 | ACTIVE |
| CUST-102 | BLOCKED |
| CUST-103 | ACTIVE |

| Ürün | Fiyat | Stok |
|---|---|---|
| P100 Kulaklık | $150 | 100 |
| P200 Klavye | $80 | 50 |
| P300 Monitör | $450 | **1** |
| P400 Laptop | $1200 | 10 |

**Senaryolar** (`tests/orders/`, `scripts/run_scenarios.py` → `tests/test-results.md`)

| # | Girdi | Beklenen |
|---|---|---|
| T1 | ORD-1001: CUST-101, P100×2 + P200×1, EXPRESS | CONFIRMED, $380 + $15 = **$395** |
| T2 | ORD-1002: quantity −1 | REJECTED / INVALID_ORDER |
| T3 | ORD-1003: P300×5 | REJECTED / INSUFFICIENT_STOCK, stok değişmez |
| T4 | ORD-1004: CUST-102 | REJECTED / CUSTOMER_BLOCKED |
| T5 | ORD-1005: P100×2, P200×1, P400×1, EXPRESS | Map 3 kalem; 1580 − 158 + 15 = **$1437** |
| T6 | ORD-1006: `TRANSIENT_FAILURE` | 2 hata, 3. denemede CONFIRMED; Payments.attempts = 3 |
| T7 | ORD-1007: `PERMANENT_FAILURE` | REJECTED / PAYMENT_DECLINED; rezervasyon release, stok aynı |
| T8 | T1 dosyası farklı adla tekrar | DuplicateIgnored; Payments 1 kayıt, stok tek düşüm |
| T9 | T1 ve T5 öncesi/sonrası stok | onHand/available doğru azalmış, reserved = 0 |
| T10 | T1 sonrası P100 → $200, ardından ORD-1010 | ORD-1001 hâlâ $395; ORD-1010 $200 fiyatla |
| T11 | Scheduler açık, 1 tick | S3'te rapor; sayılar DB ile tutarlı |
| T12 (ek) | ORD-1201 ve ORD-1202: P300×1, aynı anda paralel upload | Biri CONFIRMED, diğeri OUT_OF_STOCK; stok 0, eksi yok |
| T13 (ek) | ORD-1301, `notification: FAILURE` | CONFIRMED, notificationStatus=FAILED, tek ödeme |

`run_scenarios.py`: DB'yi resetler → her dosyayı yükler → `ListExecutions` ile bitişi bekler → DB'yi okur → beklenen/gerçek tablosunu yazar.
Her test için konsol ekran görüntüsü `docs/screenshots/` altına.

---

## 11. Repo Yapısı

```
se4458-assignment3/
├── PLAN.md
├── README.md
├── template.yaml
├── samconfig.toml               # secret yok, sadece stack/region
├── .gitignore                   # .aws-sam/, .env, *.pem, __pycache__
├── statemachines/
│   ├── order-processing.asl.json
│   └── reporting.asl.json
├── functions/
│   ├── shared/python/shared/    # layer: db.py, errors.py, money.py, logging.py
│   ├── load_order/app.py
│   └── … (14 klasör)
├── config/
│   ├── eventbridge-rule.json
│   └── scheduler.json
├── db/
│   ├── data-model.md
│   └── seed/{customers,products}.json
├── scripts/
│   ├── seed_db.py  reset_db.py  change_price.py
│   ├── aws_env.py  smoke_lambdas.py
│   ├── upload_order.py  run_workflow.py  scheduler.py  run_scenarios.py
│   └── cleanup.sh               # bucket boşalt + sam delete
├── tests/
│   ├── unit/                    # pytest: validate, calculate-total, simülasyon mantığı
│   ├── orders/T1_valid.json …
│   └── test-results.md
└── docs/
    ├── architecture.drawio / architecture.png
    ├── screenshots/
    └── demo-script.md
```

---

## 12. Yol Haritası (Faz Faz)

### Faz 0 — AWS ve araç kurulumu *(birlikte, adım adım)*
> Hesap AWS'nin yeni "project" deneyiminde (Free plan). Root kullanıcı ve IAM Identity Center adımları bu hesap tipinde geçerli değil.

1. ✅ Lokal: `brew install awscli aws-sam-cli` (aws-cli 2.43.7, SAM CLI 1.174.1).
2. AWS Builder ID'ye MFA: https://settings.aws.com → **Manage security and sign-in** → **Security** → **Register device** (iki cihaz önerilir).
3. AWS Budgets: aylık bütçe + e-posta alarmı, e-posta doğrulaması (kredi takibi için; Free plan upgrade edilmedikçe ücret çıkmaz).
4. CLI girişi: `aws login --profile se4458` → tarayıcıda proje seçilir (oturum ~12 saat, access key yok).
5. `aws sts get-caller-identity --profile se4458` ve `aws configure get region --profile se4458` ile hesap ve region'ı doğrula.
6. Service Quotas: Lambda concurrent executions değerini kontrol et (düşükse not al / artış talebi).
7. EventBridge Scheduler'ın Free plan'da çalıştığını doğrula (dokümanda adıyla listelenmiyor).

**Bitti:** `aws sts get-caller-identity` doğru projeyi gösteriyor, region belli, `sam --version` çalışıyor, MFA ve bütçe aktif.

**Durum (2026-12-12): ✅ Tamamlandı.**
- Hesap `<ACCOUNT_ID>`, rol `AccountFullAccessRole` (aws login, profil `se4458`), region `eu-north-1`.
- Builder ID MFA (TOTP) kayıtlı; bütçe `se4458-monthly-budget` ($5/ay) aktif.
- Lambda concurrent executions kotası: **400** (yeterli).
- Lambda, Step Functions, DynamoDB, S3, EventBridge, Scheduler, CloudFormation API'leri erişilebilir (list çağrıları başarılı). Scheduler'da kaynak oluşturma Faz 5'te fiilen doğrulanacak.

### Faz 1 — İskelet, veritabanı, bucket'lar
1. `git init`, `.gitignore`, GitHub repo (private başla, teslimde public ya da hocayı collaborator ekle).
2. `template.yaml`: parametreler, 4 tablo + GSI, 2 bucket (EventBridge açık), layer.
3. `sam build && sam deploy --guided` (ilk deploy).
4. `seed_db.py` + `reset_db.py`; konsolda veriyi kontrol et.

**Bitti:** Tablolar ve bucket'lar AWS'de, seed verisi görünüyor, ilk commit.

**Durum (2026-12-12): ✅ Tamamlandı.**
- Stack `se4458-order-processing` (eu-north-1): 4 tablo (`ProcessedDateIndex` ACTIVE), `se4458-orders-<ACCOUNT_ID>` (EventBridge açık), `se4458-reports-<ACCOUNT_ID>`.
- Seed yüklendi: 3 müşteri, 4 ürün. `scripts/seed_db.py`, `scripts/reset_db.py`.
- Lokal araçlar `.venv` içinde (`requirements-dev.txt`); `aws login` oturumu için `boto3[crt]` gerekli.
- Shared Lambda layer Faz 2'ye kaydırıldı (içeriği Lambda'larla birlikte yazılacak).
- GitHub remote henüz yok (repo açılması kullanıcıyla birlikte yapılacak).

### Faz 2 — Lambda'lar
1. Shared layer: boto3 client'ları, hata sınıfları, `Money` yardımcıları, Decimal encoder, logger.
2. Saf mantık Lambda'ları + unit test: validate, calculate-total.
3. DB Lambda'ları: register, check-customer, check-product, reserve, commit, release, reject.
4. Ödeme/bildirim: process-payment (simülasyon), refund, send-notification.
5. load-order, generate-report.
6. Her Lambda'yı `sam remote invoke` ile örnek event'le tek tek dene.

**Bitti:** 14 Lambda deploy edildi, unit testler geçiyor, her biri tek başına doğru çıktı veriyor.

**Durum (2026-12-12): ✅ Tamamlandı** (branch `faz-2-lambdas`).
- Layer `se4458-shared` + 14 Lambda (`se4458-<ad>`), python3.13/arm64, JSON loglama, log retention 30 gün.
- Unit testler: 37/37 (`tests/unit`: doğrulama, fiyat, ödeme simülasyonu, rapor penceresi/özeti, ret ID'si).
- `scripts/smoke_lambdas.py`: Lambda'ları gerçek DB'ye karşı workflow sırasıyla çağırır, 40+ kontrol → ALL PASSED
  (T1 mutlu yol, replay idempotency, T8 duplicate, T3/T4, T12 son ürün yarışı, T6 retry + refund + release, T7, T2, T13, T11).
- Smoke testin yakaladığı ve düzeltilen hatalar: DynamoDB ayrılmış kelimeleri (`method`, `items` → `#amount`/`#items`, `paymentMethod`),
  LogRecord'da ayrılmış `message` anahtarı.
- Notlar: `load-order` girdisi doğrudan `$.source` (`{bucket, key}`); `send-notification` `recordOnOrder` alır
  (reject-order `persisted=false` dönerse workflow bunu false geçmeli).

### Faz 3 — Order workflow
1. `order-processing.asl.json` (DefinitionSubstitutions ile ARN'ler).
2. Konsolda Workflow Studio grafiğini kontrol et.
3. Elle `StartExecution` ile T1, T2, T4 input'larını dene (EventBridge'siz).
4. CanFulfill JSONata Choice'unu doğrula (yedek plana geçiş kararı burada).
5. Logging (ALL) ve log retention'ı ayarla.

**Bitti:** Elle başlatılan execution'larda başarılı ve ret yolları doğru, DB doğru güncelleniyor.

**Durum (2026-12-14): ✅ Tamamlandı** (branch `faz-3-order-workflow`).
- State machine `se4458-order-processing` (STANDARD) deploy edildi; logging ALL → `/aws/vendedlogs/states/se4458-order-processing`.
- `scripts/run_workflow.py` ile (EventBridge'siz, dosya S3 `manual/` altına yüklenip StartExecution) 13 senaryo:

| Test | Sonuç | Son state | DB |
|---|---|---|---|
| T1 | SUCCEEDED | OrderConfirmed | CONFIRMED, 395, COMMITTED |
| T2 | FAILED `INVALID_ORDER` | OrderRejected | REJECTED @ValidateOrder |
| T2b | FAILED `INVALID_FORMAT` | OrderRejected | `INVALID-T2b_not_json` @LoadOrder |
| T3 | FAILED `INSUFFICIENT_STOCK` | OrderRejected | REJECTED @CheckProduct |
| T4 | FAILED `CUSTOMER_BLOCKED` | OrderRejected | REJECTED @CheckCustomer |
| T5 | SUCCEEDED | OrderConfirmed | 1437 (1580 − %10 + 15) |
| T6 | SUCCEEDED | OrderConfirmed | ödeme 3 deneme (2 transient + 1 başarı) |
| T7 | FAILED `PAYMENT_DECLINED` | OrderRejected | reservation RELEASED |
| T8 | SUCCEEDED | DuplicateIgnored | T1 kaydı değişmedi |
| T10 | SUCCEEDED | OrderConfirmed | 150 |
| T13 | SUCCEEDED | OrderConfirmed | CONFIRMED, notificationStatus FAILED |
| T12a/b (paralel) | 1 SUCCEEDED + 1 FAILED `INSUFFICIENT_STOCK` | — | P300 0/0/0, eksi stok yok |

- Son stok kontrolü: P100 95, P200 46, P300 0, P400 9; tüm `reservedQuantity` = 0.
- JSONata Choice/Pass state'leri sorunsuz çalıştı → yedek plana gerek kalmadı.
- Ölçülen state geçişi (maliyet analizi için): başarılı sipariş ~18–22, ret 6–20, duplicate 7. Retry denemeleri de geçiş sayılır.
- Not: Doğrulamada (T2) ve dosya formatında (T2b) reddedilen siparişlerde müşteri sorgulanmadığı için ret bildirimi
  `SKIPPED_NO_CONTACT` olur (geçersiz dosyadaki customerId'ye güvenilmez). README Known Limitations'a yazılacak.

### Faz 4 — S3 → EventBridge tetikleme
1. Rule + InputTransformer + SFN hedef rolü.
2. (Ops.) Hedef retry policy + DLQ.
3. `upload_order.py T1` → execution otomatik başlıyor mu?
4. Negatif kontrol: `reports/` veya `.txt` yüklemesi workflow tetiklememeli.

**Bitti:** Dosya yükleyince workflow kendiliğinden çalışıyor, ilgisiz yüklemeler filtreleniyor.

**Durum (2026-12-14): ✅ Tamamlandı** (branch `faz-4-eventbridge-trigger`).
- `template.yaml`: `se4458-order-uploaded` rule (pattern §7, InputTransformer → `{"source": {bucket, key, eventId, eventTime}}`),
  hedef rolü (`states:StartExecution`, yalnızca bu state machine; `aws:SourceAccount` koşulu),
  RetryPolicy 24 saat / 185 deneme, DLQ `se4458-eventbridge-dlq` (SQS, 14 gün, SSE; queue policy yalnızca bu rule'a izin verir).
- `scripts/upload_order.py` (plandaki `upload_order.sh` yerine, diğer scriptlerle aynı profil/bölge): dosyayı `incoming/`'a yükler,
  EventBridge'in başlattığı execution'ı input'taki key'den bulur, sonucu ve DB kaydını yazdırır. `--key` ile negatif kontrol.
- Sonuçlar (S3 yüklemesiyle, elle StartExecution yok): T1 CONFIRMED 395, T4 CUSTOMER_BLOCKED, T2b INVALID_FORMAT,
  T6 CONFIRMED, T7 PAYMENT_DECLINED + RELEASED, T8 DuplicateIgnored.
- T12a/b aynı anda yüklendi: ikisi de CheckProduct'tan geçti, gerçek yarış ReserveInventory transaction'ında çözüldü
  (ORD-1201 CONFIRMED, ORD-1202 `OUT_OF_STOCK` @ReserveInventory, P300 0/0/0). Faz 3'teki koşuda ise ikinci sipariş
  daha CheckProduct'ta elenmişti → iki savunma katmanı da gerçek ortamda görüldü (video için iyi örnek).
- Negatif kontroller: `notes/x.json`, `manual/x.json`, `incoming/x.txt` → 30 sn içinde execution yok. DLQ boş.
- DLQ yolu zorla (izni bozarak) test edilmedi; README'de "tasarım gereği" olarak anlatılacak.

### Faz 5 — Raporlama + Scheduler
1. `reporting.asl.json` + generate-report.
2. Scheduler (önce ENABLED, test, sonra tekrar DISABLED).
3. Boş dönem ve dolu dönem raporlarını S3'te kontrol et.

**Bitti:** Scheduler kendiliğinden çalışıyor, rapor S3'te, sayılar DB ile tutarlı.

**Durum (2026-12-14): ✅ Tamamlandı** (branch `faz-5-reporting`).
- `statemachines/reporting.asl.json` (STANDARD): GenerateReport (Lambda) → HasOrders (Choice) → [MarkEmptyReport (Pass)]
  → SaveReport (doğrudan `aws-sdk:s3:putObject`) → ReportGenerated; Catch → ReportFailed. Logging ALL, 30 gün.
- `template.yaml`: `se4458-reporting` state machine, `se4458-report-schedule` (EventBridge Scheduler, varsayılan **DISABLED**,
  `cron(0/5 * * * ? *)` Europe/Istanbul, FlexibleTimeWindow OFF, input `{"scheduledTime": "<aws.scheduler.scheduled-time>", "windowMinutes": 5}`,
  retry 5 / 1 saat), scheduler rolü (yalnızca bu state machine'i başlatabilir). Parametreler: `ReportScheduleState`,
  `ReportScheduleExpression`, `ReportScheduleTimezone`, `ReportWindowMinutes` (production: `cron(0 23 * * ? *)` + 1440).
- `scripts/scheduler.py status|on|off|run`: on/off doğrudan schedule'ı günceller; bir sonraki `sam deploy` yine DISABLED yapar.
- Testler:
  - Boş dönem: tüm sayılar 0, `note = "No orders processed in this period"`.
  - Dolu dönem (T1 + T4 + T7 + T8 duplicate): total 3, başarılı 1, ret 2, gelir 395, `rejectionsByReason` CUSTOMER_BLOCKED 1 / PAYMENT_DECLINED 1;
    duplicate sayılmadı.
  - **T11 (otomatik):** scheduler açıldı → 13:20 (İstanbul) tick'inde kendiliğinden çalıştı; `scheduledTime` 10:20:00Z, pencere
    10:15–10:20 UTC, rapor `reports/2026/12/14/report-20261214T102000Z.json`, sayılar DB ile aynı. Ardından DISABLED.
- Yakalanan hata: `Body = States.JsonToString(...)` S3'e çift kodlanmış (tırnaklı) JSON yazıyordu → `Body.$ = $.report`
  (Step Functions objeyi kendisi serileştiriyor). Hatalı test raporu S3'ten silindi.
- Not: `scheduledTime` gerçek başlama değil planlanan zaman olduğu için (çalışma ~28 sn gecikti) pencereler boşluksuz/çakışmasız kalıyor.

### Faz 6 — Test ve gözlem
1. `run_scenarios.py` ile T1–T13 → `test-results.md`.
2. Her senaryo için ekran görüntüsü (execution grafiği + DB kaydı).
3. CloudWatch Dashboard + Logs Insights sorgusu ("failedStep'e göre retler").
4. Hata matrisini (§9) gerçek çıktılarla doğrula.

**Bitti:** Tüm senaryolar beklenen sonucu veriyor ve belgelendi.

**Durum (2026-12-14): 🟡 Otomatik kısım tamam** (branch `faz-6-scenarios`); ekran görüntüleri kullanıcıyla yapılacak.
- `scripts/run_scenarios.py [--scheduler]`: DB'yi resetler, her siparişi `incoming/`'a yükler (EventBridge yolu), sonucu
  workflow durumu + DynamoDB (sipariş, ödeme, stok) üzerinden kontrol eder, `tests/test-results.md` yazar.
  `scripts/change_price.py` (T10 için fiyat değiştirir).
- Sonuç: **13/13 PASS** (`--scheduler` ile; T11 gerçek scheduler tick'i, 10:25–10:30 UTC penceresi,
  rapor 12 / 6 / 6 / $2642 = DB ile birebir). Scheduler testten sonra DISABLED.
  - T5: Map 3 iterasyon; T6: geçmişte 2 başarısız deneme, Payments.attempts = 3; T8: ödeme kaydı ve stok birebir aynı;
    T9: stok = seed − CONFIRMED siparişlerdeki adetler, reserved 0; **T10 artık gerçek**: P100 $150 → $200 sonrası
    ORD-1001 $395 (P100 $150 snapshot), ORD-1010 $200.
  - T12 bu koşuda kaybeden sipariş CheckProduct'ta elendi (INSUFFICIENT_STOCK); Faz 4 koşusunda ReserveInventory'de
    (OUT_OF_STOCK). İkisi de kabul edilir sonuç; README'de iki katman olarak anlatılacak.
- CloudWatch: dashboard `se4458-order-processing` (order/reporting workflow çalışmaları, EventBridge rule + DLQ,
  tüm Lambda hata/throttle, retlerin reason/failedStep tablosu, son sonuçlar ve WARN logları).
  Kayıtlı Logs Insights sorguları: `se4458/rejections-by-failed-step`, `se4458/order-timeline` (orderId'yi değiştirerek
  tek siparişin adım adım akışı). İkisi de gerçek loglarla denendi.
- Hata matrisi (§9): testlerle doğrulananlar → bozuk JSON, doğrulama, bloklu müşteri, stok (kontrol + yarış), geçici/kalıcı
  ödeme, bildirim, duplicate. Hata enjekte etmeden tetiklenemeyenler (transaction çakışması, commit sonrası beklenmeyen
  hata → refund/release, Lambda throttle) README'de tasarım olarak anlatılacak.
- Kalan (kullanıcıyla): konsolda iki workflow'un grafiğini kontrol (Faz 3 adım 2) ve `docs/screenshots/` ekran görüntüleri.

### Faz 7 — Dokümantasyon
1. Mimari diyagram (draw.io, AWS ikonları) → `docs/architecture.png`.
2. README bölümleri (§13).
3. `config/` kopyaları, `db/data-model.md`.
4. Secret taraması: `git grep -iE "AKIA|secret|password"`.

**Bitti:** README hocanın istediği tüm başlıkları içeriyor, repo erişilebilir.

**Durum (2026-12-14): 🟡 Dokümanlar tamam** (branch `faz-7-docs`); GitHub repo ve video linki bekliyor.
- `README.md` (İngilizce): §13'teki 12 başlık + Cost Analysis + Repository Structure. Varsayımlar A1–A19 beşli formatta;
  Q1–Q5 gerçek sistemle (ölçülen geçiş sayıları, Service Quotas değerleri: StartExecution 800/150 sn⁻¹,
  StateTransition 800/800 sn⁻¹, Lambda concurrency 400) cevaplandı.
- Maliyet: liste fiyatları (us-east-1 referans), proje gerçek kullanımı < $1, 100k sipariş/saat ≈ $56/saat (Standard ≈ $50),
  Express ≈ $0.60/saat → Q1'de Standard üst + Express alt workflow önerisi.
- `docs/architecture.svg` (elle çizilmiş SVG, GitHub'da doğrudan görünür). draw.io yerine SVG seçildi; kullanıcı gözden geçirecek.
- `config/eventbridge-rule.json`, `config/scheduler.json`: deploy edilmiş yapılandırmadan dışa aktarıldı (hesap no → `<ACCOUNT_ID>`).
- `db/data-model.md`: tablolar, alanlar, stok modeli, GSI, örnek kayıtlar (gerçek T1/T7 kayıtlarından), erişim kalıpları.
- Secret taraması temiz; hesap numarası PLAN.md'de `<ACCOUNT_ID>` ile değiştirildi (önceki commit'lerde duruyor; kimlik bilgisi değil).
- Kalan: GitHub repo (kullanıcı), README'ye video linki (Faz 8), `docs/screenshots/` (kullanıcıyla).

### Faz 8 — Video
1. `docs/demo-script.md` (§14) → prova.
2. Kayıt öncesi: `reset_db.py`, Scheduler ENABLED, eski execution'ları ayır.
3. Kayıt (5–10 dk) → YouTube unlisted veya Drive (repoya koyulmaz).

**Bitti:** Video 9.2'deki 12 maddenin hepsini gösteriyor, link herkese açık erişilebilir.

**Durum (2026-12-14): 🟡 Senaryo hazır** (branch `faz-8-demo-script`); prova, ekran görüntüleri ve kayıt kullanıcıda.
- `docs/demo-script.md`: 9 sahne (~10 dk), 9.2'nin 12 maddesinin sahne eşlemesi, her sahnede gösterilecek ekran /
  yapılacak işlem / söylenecekler; kayıt öncesi ve sonrası kontrol listesi; `docs/screenshots/` listesi.
- Zamanlama: scheduler kayıttan 1–2 dk önce açılır; 5 dakikalık tick'lerden biri sahne 4–7'deki siparişlerden sonra
  düşer ve sahne 8'de gösterilir.
- Komutlar kuru çalıştırıldı (T1, T2, T3, T4, T6, T7, T13, T8 S3 yüklemesiyle): beklenen durumlar, stok P100 98 / P200 47,
  ORD-1001 tek ödeme. Ardından DB resetlendi, `incoming/` temizlendi, scheduler DISABLED.

### Faz 9 — Temizlik ve teslim
1. Scheduler DISABLED → `cleanup.sh` (bucket'ları boşalt, `sam delete`).
2. Billing'de kalan kaynak/ücret kontrolü.
3. GitHub URL + video URL teslim.


**Durum (2026-12-14): 🟡 Script hazır, çalıştırılmadı** (branch `faz-9-cleanup`).
- `scripts/cleanup.py` (plandaki `cleanup.sh` yerine, diğer scriptlerle aynı Python/profil): scheduler DISABLED → iki bucket'ı
  boşalt → `se4458-order-processing` stack'ini sil ve bekle → SAM'in versiyonlu deploy bucket'ını boşalt ve
  `aws-sam-cli-managed-default` stack'ini sil (`--keep-sam-bucket` ile atlanır) → stack dışı kalıntılar (log grupları,
  layer versiyonları) → kalanları listele. Silmeden önce stack adını yazmayı ister; `--dry-run` hiçbir şey değiştirmez.
- `--dry-run` denendi: 64+ stack kaynağı, 3 bucket (orders 1, reports 4, SAM 32 nesne/versiyon), 16 log grubu, 1 layer versiyonu.
- AWS Budget silinmez (ücretsiz, hesabı izlemeye devam eder).
- Sıra: video kaydı → link kontrolü → `cleanup.py` → birkaç gün sonra Billing kontrolü → teslim.

---

## 13. README İskeleti

1. Application Overview
2. System Architecture (diyagram + bileşenler)
3. Workflow Descriptions (her iki ASL, state tablosu, konsol grafikleri)
4. Database Design and Selection (tablolar, GSI, stok modeli, idempotency)
5. Business Assumptions and Design Decisions (§8, beşli formatta)
6. Error Handling (§9)
7. Deployment and Configuration Instructions (önkoşullar, `sam deploy`, seed, scheduler açma/kapama, cleanup)
8. Test Scenarios and Results (`test-results.md` özeti + linkler)
9. Architecture and Scalability Questions
   - Q1 Standard vs Express: exactly-once, görsel geçmiş, süre; maliyet hesabı (sipariş başına geçiş sayısı × 100k)
   - Q2 DynamoDB: bağlantısız erişim, on-demand ölçek, koşullu yazma; sıcak ürün partition limiti
   - Q3 Paralel vs sıralı: Parallel/Map dalları ve bağımlılık zinciri
   - Q4 100k/saat: hesap kotaları (StartExecution, state transition, Lambda concurrency; değerler Service Quotas'tan), sıcak ürün, SQS tamponu + DLQ, FIFO ile ürün bazlı sıralama
   - Q5 Tutarlılık: T12 sonuçları, rezervasyon + commit transaction'ı, telafi yolu
10. Cost Analysis (hocanın isteği, 2026-12-14): neden AWS (Azure Logic Apps yerine), kullanılan servislerin
    fiyatlandırması (eu-north-1), bu projenin gerçek maliyeti (ölçülen geçiş sayıları × çalıştırma sayısı, Lambda, DynamoDB
    on-demand, S3, CloudWatch Logs), 100k sipariş/saat projeksiyonu (Standard ~20 geçiş × 100k = 2M geçiş/saat) ve
    Express karşılaştırması, maliyeti düşük tutan kararlar (Scheduler DISABLED, 30 gün log, PAY_PER_REQUEST, cleanup, $5 bütçe alarmı)
11. Known Limitations
12. Demo Video Link

---

## 14. Video Senaryosu Taslağı (Faz 8'de detaylanacak)

| Süre | Sahne | Karşıladığı madde |
|---|---|---|
| 0:00–1:00 | Mimari diyagram + temel kararlar | Mimari, kararlar |
| 1:00–1:45 | Lambda listesi, DynamoDB tabloları ve seed verisi | Lambda'lar, DB yapısı |
| 1:45–2:30 | İki workflow'un grafiği (Choice/Parallel/Map/Retry/Catch) | Her iki workflow |
| 2:30–4:00 | T1 upload → otomatik execution → grafik → DB'de CONFIRMED + stok düşümü | Otomatik tetikleme, Parallel/Map, DB güncellemesi |
| 4:00–5:30 | T4 / T3 / T7 → kırmızı execution, failedStep, CloudWatch | Başarısız sipariş, hata yönetimi, monitoring |
| 5:30–6:30 | T6 retry event'leri, T13 bildirim hatası | Retry mekanizması |
| 6:30–7:15 | T8 duplicate → DuplicateIgnored, Payments tek kayıt | Duplicate |
| 7:15–7:45 | T12 eşzamanlı son ürün | Tutarlılık (bonus) |
| 7:45–9:00 | Scheduler tick → reporting execution → S3'teki rapor | Scheduler, rapor |
| 9:00–9:30 | Sınırlamalar + kapanış | Varsayımlar |

---

## 15. Riskler ve Açık Noktalar

| Risk | Önlem |
|---|---|
| Yeni hesapta düşük Lambda concurrency kotası | Faz 0'da kontrol; ortak Retry + jitter; gerekirse Map MaxConcurrency'yi düşür |
| JSONata Choice beklendiği gibi çalışmazsa | Pass + JSONPath filtre yedek planı (Faz 3) |
| S3 key encoding | `unquote_plus` + dosya adı kuralı |
| Scheduler'ın açık unutulması / maliyet | Varsayılan DISABLED, bütçe alarmı, `cleanup.sh` |
| GSI'ın eventual consistency'si | Rapor penceresi geçmişe dönük; sınırlama olarak yazılır |
| Kayıt öncesi kirli veri | `reset_db.py` + kayıt kontrol listesi |
