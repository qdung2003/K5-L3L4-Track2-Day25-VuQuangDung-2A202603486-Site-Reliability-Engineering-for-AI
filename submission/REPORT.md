# Báo cáo Day 25: SRE cho dịch vụ LLM

Họ tên: Vũ Quang Dũng · MSSV: 2A202603486 · Máy đo: 12th Gen Intel Core i7-1255U, 10 lõi (12 luồng), Windows 11 Home 10.0.26200, Python 3.13.15

Mọi số liệu dẫn kèm đường dẫn tệp trong `results/`. Số "trước" lấy từ `results/before/` (bản starter, `python lab.py all --out results/before`). Các bước trung gian nằm trong `results/steps/<bước>/`, mỗi bước sinh bằng `lab.py --out`.

## Phần A: SLI, SLO và baseline

**A1.** Mình chọn hai SLI, đo ở gateway (chính là điểm khách hàng nhìn thấy) cho từng request trong log JSON:

- **Availability**: tỉ lệ request có `status = 200` trên tổng số request hợp lệ. SLO là 99% trong 30 ngày. Lab tính cả 429 `tenant_rate_limit` là lỗi. Ở production, mình sẽ loại 429 của tenant vượt hợp đồng ra khỏi mẫu số, vì đó là hành vi mong muốn chứ không phải dịch vụ hỏng.
- **Latency**: tỉ lệ request thành công có **TTFT ≤ 800 ms**, với mục tiêu p95. `good_rate` gộp cả hai điều kiện: thành công **và** TTFT trong SLO. TPOT được theo dõi như một SLI riêng (`tpot_ms`), không gộp vào latency.

Lý do tách TTFT và TPOT: hai số này do hai cơ chế khác nhau quyết định và nhỏ khác nhau một bậc độ lớn. Ở baseline, TTFT p50 = 136,2 ms còn TPOT p50 = 8,72 ms/token (`results/baseline.json`).

- **TTFT** gồm hàng đợi decode slot, retry, backoff và prefill. Đây là phần mà policy của gateway (shedding, retry, fallback) tác động trực tiếp, và là độ trễ người dùng cảm nhận khi chat streaming.
- **TPOT** phụ thuộc tốc độ decode của model, chẳng hạn `fallback-small` nhanh gấp đôi `main-large`.

Tổng thời gian ≈ TTFT + (n_out − 1)·TPOT phụ thuộc độ dài câu trả lời. Một câu 1000 token có total khoảng 9 s dù hệ thống hoàn toàn khoẻ. Nếu gộp thành một con số "latency", cảnh báo sẽ bắn theo độ dài câu trả lời và che mất lúc TTFT xấu đi vì hàng đợi. Hai số này cũng tối ưu theo hai hướng ngược nhau: batch lớn tăng thông lượng nhưng làm TPOT xấu đi, còn cắt hàng đợi cải thiện TTFT.

**A2.** Mình tự tính p95 từ `results/baseline.requests.jsonl`, gồm 137 request, cả 137 đều 200:

```python
import json, statistics
tt = sorted(r["ttft_ms"] for r in map(json.loads, open("results/baseline.requests.jsonl"))
            if r["status"] == 200)                  # TTFT chỉ có khi thành công
print(tt[int(0.95 * len(tt))])                      # nearest-rank như vlab/gateway.py:pct -> 196.7
print(statistics.quantiles(tt, n=100)[94])          # nội suy (exclusive) -> 197.2
print(statistics.quantiles(tt, n=100, method="inclusive")[94])  # -> 186.8
```

Cách nearest-rank `sorted[int(0,95·137)] = sorted[130]` cho **196,7 ms**, khớp đúng `ttft_ms.p95 = 196.7` trong `results/baseline.json`. Hai cách nội suy cho 197,2 ms và 186,8 ms, lệch tới khoảng 10 ms. Nguyên nhân là với n = 137, phân vị 95 rơi vào giữa hai rank, và vùng đuôi thưa nên mỗi phương pháp chọn hoặc nội suy giữa hai điểm khác nhau. Khi so p95 giữa hai hệ thống, cần dùng cùng phương pháp và ghi kèm cỡ mẫu.

**A3.** Error budget 30 ngày với SLO 99%:

- 30 ngày = 30 × 1440 = 43 200 phút, nên budget = (1 − 0,99) × 43 200 = **432 phút**.
- Ở mức 300 req/phút: 300 × 43 200 = 12 960 000 request mỗi 30 ngày, nên budget = 1% × 12 960 000 = **129 600 request lỗi**.

## Phần B: Resilience dưới chaos

**B1.** Bảng trước/sau theo từng hook. Mỗi dòng cộng dồn thay đổi của dòng trên. Retry gồm `is_retryable`, `backoff_delay` và `max_attempts = 3` gộp trong một dòng, vì nếu sửa riêng một hook thì retry chưa xảy ra.

| Thay đổi | errors: success / p95 / amp | outage: success / p95 / amp | ratelimit: success / p95 / amp |
|---|---|---|---|
| starter (`results/before/chaos.json`) | 0,7681 / 166,9 / ×1,0 | 0,0 / – / ×1,0 | 0,8519 / 214,8 / ×1,0 |
| + retry 5xx, full jitter (`results/steps/b1-retry/`) | 1,0 / 326,6 / ×1,29 | 0,0 / – / **×3,0** | 0,8519 / 194,5 / ×1,0 |
| + `CircuitBreaker` (`results/steps/b2-breaker/`) | 1,0 / 287,3 / ×1,29 | 0,0 / – / ×0,304 | 0,8395 / 241,9 / ×1,0 |
| + `fallback_model` (`results/steps/b3-fallback/`) | 1,0 / 292,2 / ×1,29 | **1,0** / 294,6 / ×1,304 | 0,8519 / 175,1 / ×1,111 |
| thử: retry cả 429 theo `retry-after` (`results/steps/b4-retry429/`) | 1,0 / 270,8 / ×1,29 | 1,0 / 303,3 / ×1,304 | 0,9136 / **2196,2** / ×1,432 |
| **bản nộp**, cộng thêm phần C (`results/chaos.json`) | **1,0** / 280,1 / ×1,29 | **1,0** / 288,0 / ×1,304 | 0,8519 / 217,2 / ×1,074 |

Giải thích từng bước theo cơ chế:

- **Retry.** Với lỗi ngẫu nhiên 20%, xác suất 3 lần liên tiếp đều lỗi là 0,2³ = 0,8%, nên success đạt 1,0. Số lượt gọi kỳ vọng là 1 + 0,2 + 0,04 ≈ 1,24, khớp với amp ×1,29. Nhưng ở `outage`, mỗi request đập 3 lần vào model đã chết, nên amp lên ×3,0 mà success vẫn bằng 0. Đây là khuếch đại tải thuần tuý.
- **Breaker.** Sau 5 lỗi liên tiếp, breaker mở và ngừng gọi `main-large`. Mỗi 2 s, nó cho một probe đi qua ở trạng thái half-open, nên amp của `outage` giảm còn ×0,304.
- **Fallback.** Khi breaker mở, request được chuyển sang `fallback-small`: success của `outage` tăng từ 0 lên 1,0, `fallback_share = 1.0`, TTFT p95 288,0 ms. Backoff dùng full jitter `U(0, min(0,3 s, 0,05·2^n))`. Trần 0,3 s giữ cho hai lần chờ cộng lại vẫn dưới 800 ms.

**B2.** Mình retry các mã **500, 502, 503, 504**, vì đây là lỗi tạm thời phía server: quá tải, stream đứt, timeout. Mình không retry 429 (xem B3) và mọi mã 4xx khác.

400, 401, 403, 404 là lỗi do chính request: body sai, key sai, model không tồn tại. Gửi lại y nguyên sẽ nhận lại y nguyên câu trả lời. Retry những mã này gây ba tác hại:

1. Nhân tải lên provider mà không cứu được request nào.
2. Trả lỗi cho client chậm hơn, vì phải chờ thêm các lần backoff.
3. Trong gateway này, `br.record(status == 200)` được gọi sau **mỗi** lần thử (`vlab/gateway.py`). Ba lần retry một lỗi 401 đếm thành ba lỗi liên tiếp, nên chỉ vài request có key sai là đủ **mở breaker của một model đang khoẻ** và đẩy toàn bộ khách hàng sang fallback. Với 401, gọi lặp còn có thể kích hoạt cơ chế chống lạm dụng của provider.

**B3.** Ở `ratelimit`, quota là 15 000 ITPM/key, tức 250 token/s. Mỗi request có 72 input token (`input_tokens` trong `results/baseline.requests.jsonl`), nên chỉ phục vụ bền vững được khoảng 3,5 req/s, trong khi tải tới là 8 req/s.

So sánh hai cách xử lý, đo trong `results/steps/b4-retry429/chaos.json` và `results/chaos.json`:

| Chỉ số | Không retry 429 (bản nộp) | Retry 429 theo `retry-after` |
|---|---|---|
| success | 0,8519 | 0,9136 |
| p95 TTFT | 217,2 ms | **2196,2 ms** |
| good_rate | 0,8519 | **0,8148** (giảm) |
| amp | ×1,074 | ×1,432 |

Retry theo `retry-after` cứu được success, nhưng p95 TTFT tăng gấp khoảng 10 lần và good_rate lại **giảm**. Có hai lý do theo cơ chế:

1. Provider làm tròn `retry-after` lên tối thiểu 1 s (`max(1, round(wait))`), nên mỗi request đã retry chắc chắn vượt SLO 800 ms.
2. Quota là tài nguyên tổng không đổi. Request đi retry tiêu token mà request mới lẽ ra dùng được để trả lời ngay, nên số request "tốt" giảm.

ITPM tính theo key chứ không theo model, nên fallback cũng không cứu được. Phần amp ×1,074 trong bản nộp chính là các lượt gọi fallback bị 429 theo, vì dùng chung key.

**Lựa chọn của mình:** không retry 429 ở gateway mà trả 429 ngay, để client có deadline của mình tự quyết định. Cách giải đúng là ở tầng quota: giới hạn token theo tenant (phần C3) và xin nâng ITPM. `backoff_delay` vẫn tôn trọng `retry-after`, tức không retry sớm hơn server yêu cầu, để đúng ngữ nghĩa khi provider trả 503 kèm Retry-After.

Một hạn chế của hook: `record()` chỉ nhận `bool`, nên breaker đếm cả 429 là lỗi. Ở bước B-2, khi chưa có fallback, success của `ratelimit` giảm từ 0,8519 xuống 0,8395 (thêm 1 lần 429). Một phần có thể do breaker mở trong chuỗi 429, chặn cả những lúc quota đã hồi.

## Phần C: Công bằng giữa tenant và load shedding

**C1.** **Bước 1: ước lượng capacity.** Ở tải thấp, thời gian phục vụ trung bình là `total_ms` = 414,4 ms (trung bình trên `results/baseline.requests.jsonl`, không có hàng đợi). Theo Little, công suất là 6 slot / 0,414 s ≈ **14,5 req/s**.

**Bước 2: chọn rate.** Rate phải **lớn hơn tải bình thường của tenant lớn nhất**. Shop ở baseline danh nghĩa 8 req/s, thực tế 137 request / 15 s = 9,1 req/s. Thử rate 8 và burst 10 thì bucket chặn chính shop: baseline chỉ còn success 0,8905, với 15 lần 429 (`results/steps/c1_rate8/baseline.json`). Vì vậy mình chọn:

- **`tenant_rate_per_s = 10`**: khoảng 1,25 lần tải danh nghĩa, và khoảng 2/3 capacity, nên không tenant nào chiếm hết provider.
- **`tenant_burst = 20`**: tương đương 2 s ở rate trên, đủ hấp thụ các đợt dồn của tải Poisson.

**Bước 3: chọn `max_inflight`.** Budget TTFT 800 ms trừ đi TTFT riêng khoảng 143 ms còn khoảng 650 ms chờ, tương ứng khoảng 0,65 × 14,5 ≈ 9 request xếp hàng. Cộng 6 request đang ở slot, mình chọn **`max_inflight = 14`**. Thêm một chốt độ trễ: shed khi p95 gần đây > 650 ms **và** in-flight ≥ 10. Chốt này chỉ áp dụng khi đã có hàng đợi, nhằm tránh kẹt vĩnh viễn: `recent_p95` chỉ cập nhật khi có request xong, nên nếu shed hết thì p95 không bao giờ giảm lại.

**Bước 4: fair share khi tắc.** Riêng bucket không đủ. Noisy được 10 req/s cộng với shop 5 req/s là xấp xỉ capacity, và chặn in-flight là toàn cục nên shed nhầm cả shop. Mình thêm một quy tắc: khi in-flight ≥ 6 (bằng số slot), tenant có bucket dưới 50% (tức đang gửi vượt rate của mình) bị từ chối. Phần headroom từ 6 đến 14 vì vậy dành cho tenant nhẹ.

Đo lặp `shop.good_rate` cho thấy mức cải thiện nhỏ nhưng nhất quán:

- Không có fair-share: 0,9444 / 0,9167 / 0,9444 / 0,9167 (`results/steps/c2_nofair/`, `results/steps/c2_nofair_r1..3/`).
- Có fair-share: 0,9722 / 0,9722 / 0,9444 / 0,9722 (`results/fairness.json`, `results/steps/c3_final_r1..3/`).

**C2.** Kịch bản: noisy 30 req/s cộng shop 5 req/s, trong khi capacity khoảng 14,5 req/s.

**Trước (`results/before/fairness.json`).** Mọi request đều vào hàng đợi chung trước 6 slot, và hàng đợi dài thêm khoảng 20 request mỗi giây. Kết quả:

- shop: `good_rate` 0,1111, TTFT p50 6219,8 ms, p95 9972,4 ms, có 3 request lỗi 504 do timeout 10 s.
- noisy: `good_rate` 0,0525.
- Một số request bị từ chối phải chờ tới 10 035,5 ms mới nhận lỗi.

**Sau (`results/fairness.json`).** Noisy bị trả 195 lần 429 `tenant_rate_limit` và 4 lần 503 `shed`. Mọi request bị từ chối nhận phản hồi trong **≤ 0,1 ms** (`total_ms` trong `results/fairness.requests.jsonl`). Kết quả:

- shop: `good_rate` **0,9722**, p95 584,7 ms, chỉ 1 request bị shed.
- noisy: `good_rate` cũng tăng từ 0,0525 lên 0,3475, tức 106 request tốt so với khoảng 16 trước đó.

Lý do 503 sớm tốt hơn xếp hàng: một request vào hàng đợi khi đã chắc chắn trễ SLO vẫn chiếm slot, và đẩy **mọi** request phía sau trễ theo. Kết quả là cả hệ thống sụp: `good_rate` toàn hệ thống trước đó chỉ còn 0,0587 trên 341 request. Từ chối ngay thì client biết sớm để backoff hoặc thử lại sau, và capacity dành cho các request còn kịp đạt SLO.

**C3.** Khi gateway chạy 3 replica, mỗi replica có bucket riêng trong bộ nhớ. Nếu load balancer chia đều, giới hạn thực tế thành 3 × 10 = 30 req/s mỗi tenant. Nếu chia lệch, ví dụ sticky session, một tenant có thể bị chặn oan ở replica này trong khi còn dư ở replica khác. `max_inflight = 14` mỗi replica cũng thành 42 request dồn vào cùng 6 slot. Fair-share dựa trên in-flight cục bộ nên cũng sai.

Bản production cần:

1. **Bucket dùng chung trong Redis.** Thao tác refill và take viết thành một **script Lua** (`EVALSHA`) trên key `tenant:{id}` lưu `tokens` và `ts`. Script chạy nguyên tử trong một round trip nên không có race giữa GET và SET. Script dùng đồng hồ của Redis (`TIME`), đặt TTL cho key, và cần quyết định trước sẽ fail-open hay fail-closed khi Redis sập.
2. **Giới hạn theo token chứ không theo request.** Chi phí và quota của provider tính theo ITPM/OTPM: một request 8k token tốn gấp hơn 100 lần request 72 token. Lúc nhận request thì trừ trước `input_tokens + max_tokens`, khi xong thì hoàn lại phần output không dùng hết, theo cách giới hạn TPM của provider.
3. **Giới hạn đồng thời toàn cục.** Dùng semaphore trong Redis, hoặc đặt mỗi replica một ngưỡng = tổng slot của provider ÷ số replica gateway.

## Phần D: Capacity, đầu gối, Little's law

**D1.** Goodput (req/s) theo tải đưa vào (`results/before/ramp.csv` so với `results/ramp.csv`):

| offered (req/s) | 4 | 8 | 12 | 16 | 20 | 24 | 28 |
|---|---|---|---|---|---|---|---|
| starter: goodput | 3,5 | 6,33 | 11,83 | 15,83 | 6,67 | 7,0 | **3,0** |
| starter: p95 TTFT (ms) | 165,5 | 221,7 | 392,9 | 828,5 | 1646,0 | 3574,8 | 5411,2 |
| bản nộp: goodput | 3,5 | 6,33 | 11,83 | 15,33 | 16,17 | 15,83 | **16,67** |
| bản nộp: p95 TTFT (ms) | 165,1 | 245,3 | 426,6 | 682,9 | 546,7 | 690,5 | 689,3 |

Đầu gối (`first_step_below_slo_rps`) ở **16 req/s** cho cả hai bản (`ramp_meta.json`), vì công suất do 6 slot của provider quyết định và policy không thêm slot nào.

Khác biệt nằm ở **sau đầu gối**. Với starter, hàng đợi không giới hạn nên TTFT phình tới 5,4 s, và goodput sụp từ 15,83 xuống 3,0. Với bản nộp, request thừa bị shed hoặc giới hạn theo tenant ngay ở cửa, nên goodput giữ phẳng quanh 16. Ở 28 req/s, goodput 16,67 bằng 100% `max_goodput_rps` (16,67). `good_rate` ở bậc 16 chỉ còn 0,8762 vì 12 trên 105 request bị từ chối ngay ở cửa (ok = 93) để giữ p95 ở 682,9 ms.

**D2.** Kiểm định luật Little `L = λ·W`:

- **Thông lượng lý thuyết.** Mỗi slot bận W ≈ 0,414 s (mean `total_ms`, `results/baseline.requests.jsonl`), nên λ_max = S / W = 6 / 0,414 ≈ **14,5 req/s**. Tính từ tham số trong `vlab/provider.py`, mỗi request mất 0,12 + 31 × 0,00875 ≈ 0,39 s, cho khoảng 15,3 req/s, gần với ước lượng trên.
- **Baseline.** λ = 137/15 = 9,13 req/s, nên L = 9,13 × 0,414 ≈ 3,8 < 6 slot. Không có hàng đợi, nên TTFT p95 chỉ 196,7 ms.
- **`max_goodput_rps` đo được là 16,67, cao hơn 14,5.** Lý do: goodput lấy số request tốt chia cho cửa sổ 6 s của bậc tải, trong khi các request đã được nhận vào trước khi cửa sổ kết thúc (tối đa `max_inflight` = 14) vẫn tiếp tục được phục vụ sau đó. Ước lượng (14,5 × 6 + 14) / 6 ≈ 16,8 khớp với số đo 16,67.
- **Bậc 28 req/s.** λ được nhận ≈ 101/6 = 16,83 req/s, W ≈ TTFT p50 372,0 ms + 31 × 8,75 ms ≈ 0,64 s, nên L ≈ 10,8. Con số này nằm dưới trần 14, đúng như cơ chế giới hạn in-flight.

**D3.** Mục tiêu là 60 req/s trong SLO.

**Provider `main-large`.** Theo số đo, mỗi replica 6 slot chạy tốt ở 12 req/s: `good_rate` 1,0 và p95 426,6 ms (`results/ramp.csv`). Lên 16 req/s thì đã phải shed. Lấy 12 req/s mỗi replica (khoảng 83% của 14,5) thì cần 60/12 = **5 replica**, cộng 1 dự phòng là **6 replica**. Kiểm lại theo Little: L = 60 × 0,414 ≈ 25 slot bận trên tổng 36 slot, tức khoảng 70% tải. Khi mất 1 replica thì 5 × 12 = 60, vẫn đủ.

**Quota.** 60 × 72 × 60 = 259 200 input token/phút. Nếu 3 tenant mỗi tenant 20 req/s thì mỗi key cần 86 400 ITPM, vượt mức 60 000 hiện tại. Phải xin nâng quota lên khoảng 100k/key, hoặc tách key theo replica.

**Gateway.** Mỗi request giữ một thread trong khoảng 0,41 đến 0,64 s, nên có khoảng 60 × 0,64 ≈ 39 request đồng thời. Gateway chủ yếu chờ I/O, nên 2 replica là đủ về công suất (đây là giả định, lab không đo CPU của gateway). Mình chọn **3 replica** để chịu được mất một replica hoặc một zone. Kèm theo đó: bucket chung trong Redis (C3) và `max_inflight` mỗi replica = 14 × 6 / 3 = 28.

**Fallback.** `fallback-small` có 12 slot, mỗi request khoảng 0,174 s, nên khoảng 69 req/s mỗi replica. Để chịu được việc `main-large` sập hoàn toàn ở 60 req/s, nên có 2 replica fallback.

## Phần E: Cảnh báo, runbook, postmortem

**E1.** Budget trong 30 ngày tương ứng 720 giờ. Một rule với burn rate b trên cửa sổ dài w tiêu b × w / 720 h budget. Cửa sổ ngắn bằng 1/12 cửa sổ dài, để cảnh báo tự tắt nhanh khi sự cố đã hết (`submission/alerts.json`):

| Rule | Mức | Cửa sổ dài / ngắn | Burn | % budget tiêu trong cửa sổ dài |
|---|---|---|---|---|
| `page-fast` | page | 60 / 5 phút | 14,4 | 14,4 × 1/720 = **2%** |
| `page-slow` | page | 360 / 30 phút | 6 | 6 × 6/720 = **5%** |
| `ticket-chronic` | ticket | 4320 / 360 phút | 1 | 1 × 72/720 = **10%** |

Kết quả chạy lại 30 ngày (`results/alerts.json`):

- **`fast_burn`** (25% lỗi, tức burn 25): page sau **34 phút**. Theo lý thuyết, cửa sổ 1 h vượt 14,4 sau 14,4/25 × 60 ≈ 34,6 phút. Sự cố tiêu 4,66% budget.
- **`slow_burn`** (8% lỗi, tức burn 8): page sau **273 phút**, theo lý thuyết 6/8 × 360 = 270 phút. Sự cố chỉ tiêu 2,4% budget, vì xảy ra từ 02:00 đến 08:00 khi traffic ban đêm còn 80 req/phút.
- **`chronic`** (burn 2): mở ticket sau 2200 phút và **không page**. Sự cố tiêu 19,13% budget.
- **`blip`** (3 phút ở 30%): burn trên cửa sổ 1 h chỉ là 30 × 3/60 = 1,5, dưới 14,4, nên **không page**.
- Các spike 1 phút ở 5% không gây page nào, `noise_pages` = **0**.

So với rule starter (5 phút / 5 phút, burn 1, trong `results/before/alerts.json`): rule cũ page cả `blip` lẫn `chronic`, không mở ticket nào, và có `noise_pages` = 5.

**E2. Runbook cho `page-fast`** (cửa sổ 1 h và 5 phút đều có burn > 14,4: nếu kéo dài 1 h sẽ mất 2% budget).

1. **Triệu chứng.** Tỉ lệ lỗi trên 14,4% (≈ 14,4 × 1%) ở cả cửa sổ 5 phút lẫn 1 giờ. Có thể kèm TTFT p95 vượt 800 ms.
2. **Cần xem gì** (log JSON mỗi request và span GenAI):
   - Đếm `status` × `reason` trong 15 phút gần nhất. `provider_503`/`provider_504` nghĩa là provider lỗi. `breaker_open` nghĩa là breaker đã ngắt. `provider_429` nghĩa là hết quota ITPM. `shed` hoặc `tenant_rate_limit` nghĩa là gateway đang tự bảo vệ trước quá tải.
   - Nhóm theo `tenant` để xem có tenant nào chiếm phần lớn lỗi không.
   - Nhóm theo `model` và `fallback` để xem fallback có đang gánh tải không.
   - Xem `attempts` trung bình: amplification > 1,6 là dấu hiệu retry storm.
   - So `ttft_ms` p95 với 800 ms.
   - Trong span, so `gen_ai.request.model` với `gen_ai.response.model`, và xem `app.attempts`, `http.response.status_code`.
   - Lấy `correlation_id` của vài request lỗi để lần theo trace cụ thể.
   - Kiểm tra `/readyz` của từng replica gateway, `policy_sha256` của bản đang chạy, và các thay đổi deploy hoặc cấu hình trong 1 giờ qua.
3. **Giảm thiểu, theo thứ tự:**
   - (a) Có deploy hoặc đổi cấu hình trước lúc lỗi tăng: **rollback** trước, điều tra sau.
   - (b) Lỗi `provider_5xx` trên `main-large`: kiểm tra breaker đã mở và `fallback_model` đã bật. Nếu chưa, chuyển cứng sang `fallback-small` và chấp nhận chất lượng thấp hơn để giữ availability.
   - (c) Lỗi `provider_429`: tìm tenant tiêu nhiều input token nhất, **siết bucket của tenant ồn** và tắt retry 429. Đồng thời xin provider nâng ITPM.
   - (d) Lỗi `shed` hoặc TTFT cao mà provider vẫn khoẻ: tăng replica provider hoặc gateway, hạ `max_inflight` để giữ TTFT cho phần còn lại.
   - (e) Amplification > 1,6: giảm `max_attempts` để dập retry storm.
4. **Escalate:** sau 15 phút giảm thiểu mà burn trên cửa sổ 5 phút vẫn > 14,4, **hoặc** cả hai model cùng lỗi, **hoặc** budget 30 ngày đã tiêu > 5%. Khi đó báo cho tech lead của gateway và mở ticket hỗ trợ với provider, kèm `correlation_id` và khung giờ.
5. **Đóng:** khi burn trên cửa sổ 5 phút < 1 liên tục 30 phút, alert tự tắt, `fallback_share` về mức bình thường và cấu hình tạm đã được gỡ. Nếu sự cố tiêu ≥ 2% budget thì viết postmortem trong vòng 48 giờ.

**E3. Postmortem không đổ lỗi: sự cố `fast_burn`**

- **Tóm tắt.** Ngày 5 của chu kỳ, từ 10:00 đến 11:00 (giờ cao điểm), 25% request CSKH bị lỗi trong 60 phút. Cảnh báo `page-fast` bắn sau 34 phút. Sự cố tiêu **4,66%** error budget 30 ngày (`results/alerts.json`, `incidents.fast_burn`).
- **Tác động.** Khoảng 1/4 khách hỏi CSKH trong một giờ cao điểm (khoảng 300 req/phút) nhận lỗi. Budget còn lại của tháng giảm 4,66 điểm phần trăm. Không mất dữ liệu.
- **Timeline** (T0 = 10:00; các mốc ghi "giả định" là kịch bản minh hoạ, không có trong số đo):
  - T0: tỉ lệ lỗi tăng từ 0,1% lên 25%.
  - T+34: `page-fast` bắn (số đo).
  - T+38 (giả định): on-call nhận page, theo runbook thấy `provider_503` tập trung ở `main-large`.
  - T+45 (giả định): chuyển cứng sang `fallback-small`.
  - T+60: tỉ lệ lỗi trở về nền (số đo). Alert tắt khi cửa sổ 5 phút xuống dưới 14,4.
- **Nguyên nhân gốc (giả định).** Một thay đổi cấu hình gateway lúc 09:55 khôi phục nhầm giá trị mặc định cũ (`fallback_model = None`, `max_attempts = 1`). Cùng lúc đó, `main-large` của provider bị lỗi 503 từng phần. Policy đầy đủ (retry, breaker, fallback) lẽ ra hấp thụ được lỗi 20 đến 25%: kịch bản `errors` cho success 1,0 (`results/chaos.json`). Lỗ hổng nằm ở quy trình: thay đổi cấu hình không có review, không có canary và không có kiểm tra tự động.
- **Điều làm tốt.** Cảnh báo đa cửa sổ bắt đúng sự cố mà không gây nhiễu (`noise_pages` = 0). Cảnh báo không page `blip` 3 phút, nên on-call tin cảnh báo. Runbook chỉ ra ngay `reason` cần xem.
- **Cần cải thiện.** Phát hiện mất 34 phút, tức hơn nửa sự cố. Lúc page bắn, khoảng 34/60 phần budget của sự cố, tức hơn một nửa, đã mất. Dashboard chưa tách lỗi theo `reason` và theo `model`.
- **Action item:**
  1. Thêm CI chặn cấu hình có `fallback_model = None` hoặc `max_attempts < 2`, kèm canary 5% trong 10 phút. Chủ sở hữu: nhóm gateway. Hạn: 1 tuần.
  2. Đánh giá thêm một rule page nhanh hơn cho lỗi rất cao (cửa sổ dài ngắn hơn), chạy lại `lab.py burn` để bảo đảm `blip` vẫn không page. Chủ sở hữu: SRE on-call lead. Hạn: 2 tuần.
  3. Thêm panel tách tỉ lệ lỗi theo `reason`, `model` và `fallback`. Chủ sở hữu: nhóm observability. Hạn: 1 tuần.
  4. Diễn tập game day hằng quý với kịch bản `outage`. Chủ sở hữu: SRE lead.

## Ghi chú dùng AI

(điền)