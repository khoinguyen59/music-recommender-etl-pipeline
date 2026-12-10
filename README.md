# Music Recommender Dataset ETL Pipeline (ListenBrainz + MusicBrainz + Wikidata)

Pipeline thu thập, làm sạch, đối chiếu siêu dữ liệu (metadata) và kiểm chứng chất lượng 100% nguồn gốc thật cho bài toán gợi ý âm nhạc (Music Recommender System).

Bộ dữ liệu thành phẩm công khai (chỉ gồm dữ liệu sạch đã qua kiểm chứng 100%):
https://huggingface.co/datasets/Leonaamon123/music-recommender-dataset-clean

---

## 1. Tổng quan kiến trúc & Hạ tầng chuẩn bị

Thay vì gọi tuần tự REST API của ListenBrainz/MusicBrainz (bị giới hạn `1 req/s`, cần nhiều ngày để đạt quy mô hàng nghìn người dùng), pipeline khai thác trực tiếp các bộ **official full dumps** kết hợp xử lý phân tán trên CPU:

- **Nguồn dữ liệu chính thức (100% real provenance):**
  - **ListenBrainz Spark Parquet Full Dump** (`262.96 GB`, `1,570` file `.parquet`, `3.07` tỷ lượt nghe của `106,359` người dùng).
  - **ListenBrainz Official Feedback Dump** (`lb-feedback-full.tar.zst`, `7.34` triệu lượt `love` / `hate`).
  - **MusicBrainz Official JSON Dumps (`20261209-001001`):**
    - `release.tar.xz` (`24.32 GB` nén / `376.1 GB` JSON giải nén, `~4.8` triệu bản phát hành kèm tracklist).
    - `artist.tar.xz` (`1.75 GB` nén, `3.06` triệu nghệ sĩ toàn cầu).
  - **Wikidata API (`wbgetentities`):** bổ sung thuộc tính nhân khẩu học còn thiếu của nghệ sĩ theo lô (`50 QID/req`), kiểm tra nghiêm ngặt thuộc tính MusicBrainz Artist ID (`P434 == artist_mbid`).
- **Tài nguyên tính toán chuẩn bị (27 tài khoản Google Colab CPU):**
  - **1 tài khoản Colab CPU High-RAM (`8 vCPU`, `51 GB RAM`, `226 GB SSD`):** đóng vai trò máy xử lý trung tâm (`Master`) để tải & quét `release.tar.xz`, tra cứu `mb-artist-dump.sqlite3`, hợp nhất kết quả Wikidata, thực hiện merge tổng, kiểm chứng 100% khóa ngoại/SHA256 và đóng gói file ZIP bàn giao.
  - **26 tài khoản Colab CPU (`Worker 00 .. 25`):** chia 26 phân mảnh (shard) chạy song song cho 3 tác vụ nặng: trích xuất lượt nghe từ Spark Parquet, truy vấn Wikidata song song trên 26 IP, và enrich + kiểm chứng chất lượng ngoại tuyến theo từng người dùng.
- **Kho trung chuyển & phân phối dữ liệu:**
  - **Hugging Face Private Dataset (staging tạm):** chia sẵn các nhánh riêng biệt `meta`, `s00..s25`, `w00..w25` để 26 máy Colab đẩy và kéo dữ liệu song song ở tốc độ trung tâm dữ liệu (`~60 - 110 MB/s`) mà không xung đột git.
  - **Hugging Face Public Dataset (bàn giao chính thức):** lưu các gói ZIP sạch đã kiểm chứng cùng `manifest.json` và `README.md`.

---

## 2. Cấu trúc thư mục mã nguồn

```text
music-recommender-etl-pipeline/
├── README.md
├── requirements.txt
├── configs/
│   ├── pinned_parquet_source.json        # Nguồn ListenBrainz Spark Parquet đã chốt version + ETag
│   └── hf_cfg.example.json               # Mẫu cấu hình kết nối Hugging Face (không chứa token thật)
├── scripts/
│   ├── hf_bus.py                         # Tiện ích upload/download theo từng nhánh Hugging Face
│   ├── discover_parquet_members.py       # Quét header TAR của Spark dump -> danh sách 1,570 file Parquet
│   ├── build_global_feedback.py          # Tải, xác thực SHA256 và lập chỉ mục SQLite cho Feedback Dump
│   ├── select_targets.py                 # Lọc ứng viên chất lượng cao (valid_msid_loves >= 3, span > 60d)
│   ├── extract_parquet_shard.py          # Trích xuất song song 26 shard (hỗ trợ gom 2 đợt trong 1 lần đọc)
│   ├── build_artist_dump.py              # Tải, xác thực SHA256 và tạo chỉ mục mb-artist-dump.sqlite3
│   ├── build_metadata_mb.py              # Quét release.tar.xz (6 tiến trình, ít RAM) + tra cứu artist + finalize-wd
│   ├── wikidata_enrich_shard.py          # Truy vấn Wikidata theo lô 50 QID/req, kiểm chứng P434 == artist_mbid
│   ├── enrich_verify_worker.py           # Pre-spool SQLite, phân giải MSID, enrich & verify ngoại tuyến trên 26 máy
│   └── merge_and_verify.py               # Kiểm chứng độc lập từng archive, gộp bảng JSONL, xuất ZIP sạch lên HF
└── runtime/                              # Thư viện lõi chuẩn hóa schema, luật kiểm chứng chất lượng & xuất archive
```

---

## 3. Tiêu chuẩn chất lượng bắt buộc (Quality Gates)

Mọi người dùng trong bộ dữ liệu bàn giao đều phải vượt qua 100% các điều kiện sau (kiểm chứng hai lớp: ở bước `enrich_verify_worker.py` và kiểm chứng độc lập lại ở bước `merge_and_verify.py`):

1. **Nguồn gốc thật 100% (`lineage = rich-direct-07556c2cbbb84342ab7c90fa0ddcdf62`):** không sinh dữ liệu giả, bảo toàn toàn bộ bảng audit nguồn gốc (`listen-audit.jsonl`, `feedback-audit.jsonl`, `metadata-audit.jsonl`).
2. **Độ dài lịch sử & khối lượng nghe:** lịch sử nghe đầy đủ `> 60` ngày, số lượt nghe sạch `clean_listens > 1,000`, tối thiểu `>= 20` bản ghi (`distinct_recordings`) hoàn chỉnh.
3. **Phản hồi người dùng đã xác thực:** tối thiểu `>= 1` lượt `love` đã gắn khớp vào bản ghi hợp lệ (`verified_loves >= 1`), ưu tiên thu thập thêm người dùng có phản hồi `hate` đã xác thực (`score = -1`).
4. **Đầy đủ trường 100% trên mọi bảng:**
   - `recordings.jsonl`: có đầy đủ `title`, `artist_credit`, `artist_mbids`, `duration_ms`, `release_mbid`, `release_name`, `release_date`, và cờ `release_tracklist_verified = true`.
   - `artists.jsonl`: mọi nghệ sĩ được ghi nhận trong `artist_mbids[]` đều phải đủ trường theo đúng loại thực thể (`Person`: `gender`, `birth_date`; `Group` / `Orchestra` / `Choir`: `formed_date`).
5. **Toàn vẹn khóa ngoại 100% (FK Joinability):** `listens`, `feedback`, `interactions` -> `recordings` -> `artists` khớp tuyệt đối; không trùng `user_id` hay `listenbrainz_numeric_id`.
6. **Gói bàn giao sạch (DATA ONLY):** chỉ chứa 6 bảng dữ liệu lõi (`users`, `listens`, `feedback`, `interactions`, `recordings`, `artists`), 3 bảng audit, `manifest.json` (kèm SHA256, số dòng, dung lượng từng file) và `README.md`.

---

## 4. Quy trình triển khai chi tiết từng bước

### Chuẩn bị chung trên mỗi notebook Colab

Clone mã nguồn, cài thư viện và tạo tệp cấu hình `/content/.hf_cfg.json` (dựa trên `configs/hf_cfg.example.json`, cấp quyền `600`, không commit lên git):

```bash
git clone https://github.com/khoinguyen59/music-recommender-etl-pipeline.git /content/repo
cd /content/repo
pip install -q -r requirements.txt
cp configs/hf_cfg.example.json /content/.hf_cfg.json
# Điền username, token và tên repo staging/clean vào /content/.hf_cfg.json
chmod 600 /content/.hf_cfg.json
```

Khởi tạo sẵn 1 kho staging Private trên Hugging Face với các nhánh `meta`, `s00..s25`, `w00..w25` để 26 máy worker ghi song song không bị khóa nhánh.

---

### Giai đoạn 0: Tạo chỉ mục nguồn & Lọc ứng viên (trên 1 notebook Colab High-RAM)

1. Quét danh sách `1,570` file Parquet trong bộ Spark TAR:
   ```bash
   python scripts/discover_parquet_members.py \
     --source-json configs/pinned_parquet_source.json \
     --out-file work/all_parquet_members.json
   ```
2. Tải & lập chỉ mục toàn bộ `7.34M` dòng ListenBrainz Feedback Dump vào SQLite:
   ```bash
   python scripts/build_global_feedback.py
   ```
3. Tải & xây dựng chỉ mục ngoại tuyến `3.06M` nghệ sĩ từ MusicBrainz `artist.tar.xz`:
   ```bash
   python scripts/build_artist_dump.py --out-dir /content/mb_dumps
   ```
4. Lọc trước ứng viên đạt chuẩn (`span_days > 60`, `valid_msid_loves >= 3`, ưu tiên nhóm có `hate` và nhóm lượt nghe cao `>= 10,000`) và chia thành các đợt cân bằng không giao nhau:
   ```bash
   python scripts/select_targets.py \
     --source-index-db work/source_index_merged.sqlite3 \
     --control-db work/control.sqlite3 \
     --feedback-db /content/fb_global/lb_feedback_full.sqlite3 \
     --pinned-source configs/pinned_parquet_source.json \
     --out-dir work/targets \
     --batch-size 3000 --num-batches 2
   ```

---

### Giai đoạn 1: Trích xuất song song Spark Parquet trên 26 tài khoản Colab CPU

Trên từng tài khoản Colab `k` (`k = 0 .. 25`), chạy 1 lệnh trích xuất cho shard `k/26`. Có thể truyền cùng lúc 2 file danh sách ứng viên (`--targets-file` và `--targets-file2`) để gom 2 đợt trong **một lần đọc duy nhất** qua `262.96 GB` Spark Parquet:

```bash
python scripts/extract_parquet_shard.py \
  --shard-idx ${k} --shard-total 26 --num-buckets 26 \
  --members-file work/all_parquet_members.json \
  --targets-file work/targets/targets_batch_1.json \
  --targets-file2 work/targets/targets_batch_2.json \
  --tag1 b3 --tag2 b4 \
  --hf-repo <username>/music-etl-staging \
  --out-dir /content/p2_ext --n-conn 2
```

Mỗi worker tự chia kết quả thành 26 bucket nén `zstd` độc lập, tự kiểm tra tính hợp lệ của file nén + JSON, đóng gói `ext_sXX.tar` + `rec_mbids_sXX.txt.zst` và đẩy vào 1 commit duy nhất trên nhánh `sXX`.

---

### Giai đoạn 2: Quét MusicBrainz `release.tar.xz` & Bổ sung Wikidata song song

Chạy **song song đồng thời**:

1. **Trên 1 notebook Colab High-RAM (`Master`):** gom tập hợp tất cả `recording_mbid` từ 26 nhánh `s00..s25`, tải (12 luồng, chỉ tải 1 lần đầu) và quét 1 lượt toàn bộ `release.tar.xz` (`376.1 GB` JSON) bằng `xz -T0` + 6 tiến trình `orjson`, sau đó tra cứu nghệ sĩ ngoại tuyến trong `mb-artist-dump.sqlite3` (có thể truyền `--prev-artists-db` để tái sử dụng nghệ sĩ đã xác thực từ đợt trước):
   ```bash
   python scripts/build_metadata_mb.py --mode build-meta \
     --hf-batch b3,b4 --hf-meta-tag b34 \
     --hf-repo <username>/music-etl-staging --hf-shards 26 \
     --fb-zst /content/p2_meta_phase2_feedback_b34.sqlite3.zst \
     --prev-artists-db /content/p2_meta_b12_artists.sqlite3
   ```
2. **Song song trên 26 tài khoản Colab Worker (`0 .. 25`):** tranh thủ kéo trước bucket lượt nghe của từng đợt và lập chỉ mục vào SQLite cục bộ (`--mode spool-only`) trong lúc máy High-RAM đang quét `release.tar.xz`:
   ```bash
   python scripts/enrich_verify_worker.py \
     --worker-idx ${k} --num-workers 26 \
     --targets-file work/targets/targets_batch_1.json \
     --hf-batch b3 --ext-repo <username>/music-etl-staging \
     --spool-dir /content/p2_buckets_b3 --mode spool-only
   ```
3. **Truy vấn Wikidata song song trên 26 IP (`Worker 0 .. 25`):** ngay khi `wikidata_todo_artists.json.zst` xuất hiện trên nhánh `meta`, mỗi worker xử lý `1/26` danh sách nghệ sĩ còn thiếu trường và đẩy `wd_done_XX.json` lên nhánh `wXX`:
   ```bash
   python scripts/wikidata_enrich_shard.py \
     --todo-file /content/wd_work/todo.json \
     --shard-idx ${k} --shard-total 26 \
     --out-file /content/wd_work/wd_done_${k}.json
   ```
4. **Hoàn tất bộ SQLite metadata trên máy High-RAM (`Master`):** gộp 26 file kết quả Wikidata, nén 3 cơ sở dữ liệu (`phase2_recordings.sqlite3.zst`, `phase2_artists.sqlite3.zst`, `phase2_feedback.sqlite3.zst`) và đẩy lên nhánh `meta` của kho staging sạch cho đợt chạy:
   ```bash
   python scripts/build_metadata_mb.py --mode finalize-wd \
     --hf-batch b34 --hf-meta-tag b34 \
     --hf-repo <username>/music-etl-staging \
     --hf-out-repo <username>/music-etl-staging-b3 --hf-shards 26
   ```

---

### Giai đoạn 3: Enrich, Kiểm chứng chất lượng & Đóng gói ngoại tuyến (26 tài khoản Colab CPU)

Mỗi tài khoản Colab Worker `k` (`0 .. 25`) tải 3 file SQLite metadata nén từ nhánh `meta` (~10 giây), phân giải MSID cục bộ, đối chiếu toàn bộ metadata bản ghi/nghệ sĩ ngoại tuyến, áp dụng toàn bộ luật kiểm chứng và đóng gói các người dùng đạt chuẩn thành `shard_wXX.tar` + `worker_wXX_report.json`:

```bash
python scripts/enrich_verify_worker.py \
  --worker-idx ${k} --num-workers 26 \
  --targets-file work/targets/targets_batch_1.json \
  --hf-batch b3 --meta-tag b34 \
  --meta-repo <username>/music-etl-staging-b3 \
  --out-repo <username>/music-etl-staging-b3 \
  --spool-dir /content/p2_buckets_b3 \
  --done-dir /content/p2_done_b3 \
  --total-pq-members 1570 --mode enrich
```

---

### Giai đoạn 4: Merge tổng, Kiểm chứng 100% & Xuất bản gói sạch (trên 1 notebook Colab High-RAM)

Kéo các `shard_wXX.tar` (hỗ trợ cả cú pháp theo tổng số như `b3:26` lẫn danh sách chỉ số shard tường minh như `b3:0,1,2,...`), kiểm chứng độc lập lại từng file `.quality.bin`, gộp 6 bảng JSONL + 3 bảng audit, khử trùng lặp toàn cục `recordings.jsonl` & `artists.jsonl`, tạo `manifest.json` kèm SHA256, nén gói ZIP sạch (`DATA ONLY`) và tải thẳng lên kho công khai trên Hugging Face:

```bash
python scripts/merge_and_verify.py \
  --hf-shards b3:0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,17,18,19,20,21,22,23,24,25 \
  --hf-shards-repo <username>/music-etl-staging-b3 \
  --hf-publish-clean --skip-raw-tar \
  --out-dir /content/p2_final_BATCH3 \
  --batch-tag BATCH3
```

---

## 5. Kết quả thực tế bộ dữ liệu đã hoàn thiện (`5,013` người dùng · `105.90M` lượt nghe sạch)

Bộ dữ liệu công khai (không trùng lặp người dùng giữa 3 gói, đã kiểm chứng `ACCEPTANCE_VERIFICATION_100PCT_PASSED`):
- **Kho Public Hugging Face:** https://huggingface.co/datasets/Leonaamon123/music-recommender-dataset-clean
- **Mục lục tổng (`DATASET_INDEX.json`):** https://huggingface.co/datasets/Leonaamon123/music-recommender-dataset-clean/blob/main/DATASET_INDEX.json

### 5.1. Tổng hợp 3 gói ZIP sạch bàn giao (`0` trùng lặp người dùng)

| Gói bàn giao | Tệp ZIP (`DATA ONLY`) | User đạt 100% | User `>10k` listens | User có `hate` | Clean Listens | Verified Feedback | Interactions | Dung lượng ZIP |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **DELIVERY_21H** (Đợt 1+2) | `DELIVERY_21H/DATA_DELIVERY_21H_1765_USERS.zip` | 1,765 | 1,161 | 179 | 27,366,328 | 74,123 | 6,142,175 | 8.14 GB |
| **BATCH3** (Đợt 3) | `BATCH3/DATA_BATCH3_1948_USERS.zip` | 1,948 | 970 | 92 | 46,195,630 | 61,924 | 8,487,938 | 12.72 GB |
| **BATCH4** (Đợt 4) | `BATCH4/DATA_BATCH4_1300_USERS.zip` | 1,300 | 672 | 63 | 32,335,248 | 40,390 | 5,698,520 | 8.60 GB |
| **TỔNG CỘNG (`0` trùng lặp)** | **3 gói tách biệt** | **5,013** | **2,803** | **334** | **105,897,206** | **176,437** | **20,328,633** | **29.46 GB** |

### 5.2. Tỷ lệ lọc qua 4 đợt (`7,445` ứng viên kiểm chứng đầy đủ)

- **Đạt chuẩn 100%:** `5,013 / 7,445` (`67.3%`)
- **Bị loại:** `2,432` ứng viên (một số người dùng đồng thời vi phạm nhiều tiêu chí: `1,911` `verified_loves_below_minimum` · `768` `clean_listens_below_minimum` · `24` `fewer_than_20_complete_listened_recordings`).

### 5.3. Phân bố người dùng theo khoảng lượt nghe sạch (`clean_listens`)

Chỉ số tổng quát trên `5,013` người dùng: Min `1,000` · P25 `4,425` · **Trung vị (Median) `12,447`** · **Trung bình (Mean) `21,124`** · P75 `30,384` · P90 `53,321` · Max `147,127`.

| Khoảng `clean_listens` | Tổng user | Tỷ lệ | `DELIVERY_21H` | `BATCH3` | `BATCH4` | User có `hate` |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1,000 - 2,000` | 513 | 10.2% | 38 | 286 | 189 | 38 |
| `2,001 - 3,000` | 344 | 6.9% | 45 | 180 | 119 | 21 |
| `3,001 - 5,000` | 518 | 10.3% | 90 | 271 | 157 | 39 |
| `5,001 - 10,000` | 835 | 16.7% | 431 | 241 | 163 | 56 |
| `10,001 - 20,000` | 973 | 19.4% | 716 | 149 | 108 | 75 |
| `20,001 - 50,000` | 1,256 | 25.1% | 431 | 498 | 327 | 75 |
| `50,001 - 100,000` | 525 | 10.5% | 14 | 298 | 213 | 29 |
| `> 100,000` | 49 | 1.0% | 0 | 25 | 24 | 1 |
| **Tổng cộng** | **5,013** | **100.0%** | **1,765** | **1,948** | **1,300** | **334** |

- Đạt `> 5,000` lượt nghe sạch: **`3,638` user (`72.6%`)** · Đạt `> 10,000` lượt nghe sạch: **`2,803` user (`55.9%`)** · Đạt `> 20,000`: **`1,830` user (`36.5%`)**.

---

## 6. Bảng đo đạc thời gian thực tế (Số liệu đo trực tiếp trên 4 đợt)

Toàn bộ thời gian dưới đây là số liệu đo đạc thực tế trên 27 tài khoản Google Colab CPU (`1` High-RAM + `26` Worker):

| Giai đoạn | Tác vụ | Tài nguyên chạy | Khối lượng xử lý | Thời gian thực tế | Tốc độ / Ghi chú |
| --- | --- | --- | --- | --- | --- |
| **Giai đoạn 0** | Quét header TAR & lập danh sách Parquet | 1 Colab High-RAM | `1,570` file trong `262.96 GB` TAR | `~2 - 3 phút` | Chạy 1 lần -> `all_parquet_members.json` |
| **Giai đoạn 0** | Tải & lập chỉ mục Feedback Dump | 1 Colab High-RAM | `7.34M` dòng feedback | `~1.5 - 2 phút` | Chạy 1 lần, tái sử dụng cho mọi đợt |
| **Giai đoạn 0** | Tải & lập chỉ mục `artist.tar.xz` | 1 Colab High-RAM | `1.75 GB` (`3.06M` nghệ sĩ) | `~5 - 6 phút` | Chạy 1 lần -> `mb-artist-dump.sqlite3` (`945 MB`) |
| **Giai đoạn 0** | Tải & xác thực SHA256 `release.tar.xz` | 1 Colab High-RAM | `24.32 GB` nén (12 luồng) | `~7 - 8 phút` | `~55 MB/s`, tải 1 lần và giữ trên đĩa cho các đợt sau |
| **Giai đoạn 0** | Quét toàn bộ Spark Parquet dựng **Source Index** | 26 Colab CPU | `262.96 GB` (`3.07B` listens, `106,359` user) | **`~55 - 65 phút`** | Chạy 1 lần duy nhất để lọc toàn bộ ứng viên đạt `> 60` ngày |
| **Giai đoạn 1** | Trích xuất Spark Parquet (Đợt 1 + 2 gộp) | 26 Colab CPU | `262.96 GB` (`2,600` ứng viên) | `~35 - 40 phút` | `~90 - 115 MB/s` tổng 26 máy (1 lần đọc cho 2 đợt) |
| **Giai đoạn 1** | Trích xuất Spark Parquet (Đợt 3 + 4 gộp) | 26 Colab CPU | `262.96 GB` (`6,000` ứng viên) | **`~57 phút`** | `~92 MB/s` tổng 26 máy (`26/26` xong `zstd_verified=true`) |
| **Giai đoạn 1** | Đẩy shard trích xuất lên nhánh HF (`s00..s25`) | 26 Colab CPU | `~7 - 41 GB` nén `zstd` | `~15 - 90 giây` | Ghi song song 26 nhánh độc lập |
| **Giai đoạn 2** | Quét `release.tar.xz` cho `~3.3M` MBID (Đợt 1/2) | 1 Colab High-RAM | `376.1 GB` JSON (`6` tiến trình `orjson`) | **`21.8 - 22.4 phút`** | `~305 - 334 MB/s`, RAM ổn định `< 6 GB / 51 GB` |
| **Giai đoạn 2** | Quét `release.tar.xz` gộp Đợt 3+4 (`7.88M` MBID) | 1 Colab High-RAM | `376.1 GB` JSON (`7.81M` khớp, `1.07M` hoàn chỉnh) | **`35.7 phút`** | `2,142s` (gồm `6.7 phút` gộp SQLite, `175.6 MB/s`) |
| **Giai đoạn 2** | Pre-spool bucket vào SQLite cục bộ | 26 Colab CPU | Dữ liệu lượt nghe Đợt 3 + Đợt 4 | `~5 - 15 phút` | Chạy song song lúc máy High-RAM quét `release.tar.xz` (`0` phút chờ thêm) |
| **Giai đoạn 2** | Tra cứu nghệ sĩ ngoại tuyến | 1 Colab High-RAM | `111,641` nghệ sĩ (tái sử dụng `30,323` cũ) | **`87 giây`** | Tra cứu SQLite nội bộ `mb-artist-dump.sqlite3` |
| **Giai đoạn 2** | Bổ sung Wikidata song song (`50 QID/req`) | 26 Colab CPU | `22,561` nghệ sĩ còn thiếu trường | **`49 giây`** | Phân tải đều 26 IP, kiểm tra `P434 == artist_mbid` |
| **Giai đoạn 2** | Nén & đẩy 3 file SQLite metadata lên nhánh `meta` | 1 Colab High-RAM | `1.44 GB` zstd (`38,385` nghệ sĩ hoàn chỉnh) | **`38.5 giây`** | Upload `59.8 MB/s`; 26 worker kéo về mất `~1 - 2 phút` |
| **Giai đoạn 3** | Enrich + Verify (Đợt 1 / Đợt 2: `~50` ứng viên/máy) | 26 Colab CPU | `1,300` ứng viên/đợt | `~16 - 22 phút`/đợt | 100% xử lý ngoại tuyến |
| **Giai đoạn 3** | Enrich + Verify (Đợt 3 / Đợt 4: `~115` ứng viên/máy) | 17 - 25 Colab CPU | `5.60M` raw listens/máy | **`26 - 43 phút`** (High-RAM) · **`50 - 70 phút`** (Standard) | Đợt 4 chạy song song trong lúc máy High-RAM đang merge Đợt 3 |
| **Giai đoạn 4** | Merge + Verify 100% + Nén ZIP + Upload (`BATCH1`) | 1 Colab High-RAM | `953` user (`4.05 GB` ZIP) | **`19.4 phút`** | Đo chính xác `1,161.3s` |
| **Giai đoạn 4** | Merge + Verify 100% + Nén ZIP + Upload (`DELIVERY_21H`) | 1 Colab High-RAM | `1,765` user (`27.37M` listens -> `8.14 GB` ZIP) | **`~42 - 45 phút`** | Riêng upload `8.14 GB` lên HF mất `2.0 phút` (`66.5 MB/s`) |
| **Giai đoạn 4** | Merge + Verify 100% + Nén ZIP + Upload (`BATCH3`) | 1 Colab High-RAM | `1,948` user (`46.20M` listens -> `12.72 GB` ZIP) | **`60.7 phút`** | Đo chính xác `3,641.7s` (bật `--skip-raw-tar`) |
| **Giai đoạn 4** | Merge + Verify 100% + Nén ZIP + Upload (`BATCH4`) | 1 Colab High-RAM | `1,300` user (`32.34M` listens -> `8.60 GB` ZIP) | **`50.5 phút`** | Đo chính xác `3,027.1s` (dùng `hf_hub_download` 4 luồng) |

### Tổng hợp thời gian thực tế theo quy mô (chạy thẳng bằng pipeline hoàn chỉnh)

- **Giai đoạn chuẩn bị 1 lần duy nhất (`Source Index` + tải & lập chỉ mục toàn bộ official dumps):** `~1.2 - 1.4 giờ`.
- **Mốc bàn giao Đợt 1 + Đợt 2 (`1,765` user, `27.37M` listens, `8.14 GB` ZIP):** **`~3.8 - 4.3 giờ`** từ con số 0 (hoặc `~2.5 - 2.9 giờ` nếu đã có sẵn Source Index & dumps).
- **Mở rộng Đợt 3 + Đợt 4 (`+3,248` user, `+78.53M` listens, `+21.32 GB` ZIP):** thêm **`~3.8 - 4.3 giờ`** (nhờ gộp 1 lần trích xuất, 1 lần quét `release.tar.xz` chung, tái sử dụng `30,323` nghệ sĩ đã xác thực và chạy chồng lấp Enrich Đợt 4 trong lúc Merge Đợt 3).
- **Tổng thời gian trọn gói quy mô `5,013` user (`105.90M` listens, `29.46 GB` ZIP) chạy thẳng từ con số 0:** **`~7.5 - 8.5 giờ`** trên 27 tài khoản Colab CPU (thay vì `3 - 7 ngày` nếu gọi REST API tuần tự).

---

## 7. Lưu ý quan trọng cần tránh khi triển khai

Để pipeline vận hành trơn tru ở quy mô hàng nghìn người dùng trên 27 tài khoản Google Colab CPU, cần đặc biệt lưu ý tránh các điểm sau:

1. **Tránh gọi REST API MusicBrainz / ListenBrainz để làm giàu metadata quy mô lớn:** Giới hạn tốc độ `1 req/s` sẽ trở thành nút thắt cổ chai kéo dài nhiều ngày. Luôn tải official JSON dumps (`release.tar.xz`, `artist.tar.xz`, `feedback dump`) và xử lý ngoại tuyến; chỉ gọi API theo lô cho phần nghệ sĩ thiếu thuộc tính trên Wikidata.
2. **Tránh lọc danh sách ứng viên chỉ dựa trên tổng số dòng feedback thô của ListenBrainz:** Khoảng `62%` số dòng trong feedback dump không có `recording_msid` hợp lệ (`None`), dẫn đến tỷ lệ bị loại cao ở tiêu chí `verified_loves >= 1`. Cần lọc trước theo số lượt `love` có UUID `recording_msid` hợp lệ (`>= 3`) kết hợp độ dài lịch sử nghe `> 60` ngày trước khi chạy trích xuất.
3. **Tránh dùng chung một đối tượng `zstandard.ZstdCompressor` cho nhiều luồng nén song song:** Khi ghi đồng thời ra nhiều bucket (ví dụ 26 file `.jsonl.zst`), mỗi file phải khởi tạo một thể hiện `ZstdCompressor` riêng biệt. Khi giải nén các file zstd dạng streaming, luôn đọc qua `ZstdDecompressor().stream_reader(...)` thay vì gọi `decompress()` nguyên khối vì frame streaming không chứa sẵn độ dài tổng.
4. **Tránh giữ dữ liệu bản ghi đầy đủ trong RAM hoặc truyền hàng triệu bản ghi JSON qua IPC khi quét `release.tar.xz` (`376 GB` JSON):** Không đặt `bufsize` quá lớn khi mở `tarfile` dạng streaming (`mode="r|"`), chỉ lưu bảng xếp hạng gọn nhẹ (rank tuple) trong RAM ở mỗi tiến trình con và ghi trực tiếp bản ghi đạt chuẩn xuống đĩa trước khi gộp vào SQLite để mức sử dụng RAM luôn dưới `6 GB`.
5. **Tránh dùng Google Drive làm kho trung chuyển cho hàng chục máy chạy song song:** Dễ gặp giới hạn băng thông/API (`HTTP 403`) khi tải đồng loạt nhiều file lớn. Nên dùng Hugging Face Dataset và tách nhánh riêng cho từng worker (`s00..s25`, `w00..w25`, `meta`) để đạt tốc độ cao và tránh xung đột commit.
6. **Tránh vượt hạn mức gói miễn phí của Hugging Face Private Repo (`100 GB` dung lượng và `128 commit/giờ` mỗi repo):**
   - Gộp các file đầu ra của cùng một worker thành 1 commit duy nhất trên mỗi nhánh.
   - Luôn bật `--skip-raw-tar` khi merge để không tạo bản sao lưu trùng lặp hàng chục GB trên kho Private.
   - Sau khi đã pre-spool xong toàn bộ dữ liệu về ổ đĩa cục bộ của 26 máy Colab hoặc sau khi đã xuất bản gói sạch lên kho Public, cần xoay vòng/xóa kho staging Private cũ trước khi đẩy đợt tiếp theo (lưu ý xóa tệp trong lịch sử git không giải phóng ngay dung lượng LFS/Xet bằng việc xóa kho staging tạm).
7. **Tránh giữ nguyên thư mục archive `.quality.bin` đến tận cuối bước nén ZIP ở các đợt lớn (`2,500+` user):** Dung lượng giải nén JSONL có thể đạt `~80 GB`; cần xóa thư mục archive đầu vào ngay sau khi ghi xong và kiểm chứng đủ các bảng JSONL (trước khi nén ZIP) để đảm bảo còn dư dung lượng ổ đĩa Colab (`226 GB`).
8. **Tránh ghép dữ liệu Wikidata chỉ theo tên nghệ sĩ hoặc QID chưa xác thực:** Luôn kiểm tra nghiêm ngặt giá trị thuộc tính `P434` trên thực thể Wikidata khớp chính xác với `artist_mbid` để không làm nhiễu dữ liệu nhân khẩu học giữa các nghệ sĩ trùng tên.
9. **Tránh đóng gói kèm log chạy, báo cáo benchmark hoặc tệp cấu hình bí mật vào gói dữ liệu bàn giao và kho mã nguồn:** Giữ tách biệt tuyệt đối giữa kho dữ liệu sạch (`DATA ONLY`), tệp `.hf_cfg.json` cục bộ (đã nằm trong `.gitignore`) và mã nguồn pipeline.
10. **Tránh để các notebook Google Colab CPU Standard chạy kéo dài quá `6 - 7` giờ liên tục hoặc để rảnh chờ quá lâu giữa hai đợt:** Các phiên Colab Standard thường bị hệ thống tự thu hồi sau khoảng `6 - 7` giờ hoặc khi rảnh chờ các máy chậm hơn. Nên khởi chạy ngay đợt kế tiếp trên những notebook vừa hoàn tất, ưu tiên sao lưu dự phòng tệp SQLite đã pre-spool sang nhóm notebook High-RAM (có thời gian duy trì dài hơn), đồng thời truyền danh sách chỉ số shard tường minh (`--hf-shards b4:0,1,2,...`) cho bước merge để không bị treo chờ các shard bị ngắt giữa chừng.
11. **Tránh dùng `curl` mặc định qua HTTP/2 với quá nhiều luồng đồng thời (`8+` luồng) khi tải các tệp `.tar` dung lượng lớn (`> 2 GB`) từ Hugging Face CDN:** Các luồng HTTP/2 kéo dài dễ bị CDN ngắt giữa chừng. Nên tải qua hàm chính thức `hf_hub_download` của `huggingface_hub` (có cài thêm `hf_xet` để tận dụng tải phân mảnh tốc độ cao), giới hạn `4` luồng song song với thư mục tạm riêng theo từng luồng; nếu dùng `curl` dự phòng, luôn chỉ định `--http1.1 -C -` và không ghi tiêu đề xác thực ra log.
12. **Tránh dự trù lượng ứng viên sát đúng mục tiêu số người dùng cuối cùng:** Ngay cả khi đã lọc trước theo `valid_msid_loves >= 3`, tỷ lệ vượt qua toàn bộ cổng kiểm chứng 100% vẫn đạt khoảng `66 - 68%` (do một số bản ghi được `love` còn thiếu trường bắt buộc của nghệ sĩ/bản phát hành trên MusicBrainz/Wikidata hoặc lượt nghe sạch tụt xuống dưới `1,000` sau khi lọc). Cần chuẩn bị danh sách ứng viên đầu vào gấp khoảng `1.5` lần số người dùng mục tiêu.
