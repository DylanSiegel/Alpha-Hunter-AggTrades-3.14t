AGG3 / QUANTDEV TICK STORAGE FORMAT
===================================

Version:    AGG3 (2025)
Author:     Internal
Endianness: Little-endian throughout ("<" in struct format strings)
Runtime:    Designed for Python 3.14t, but trivially portable to C/C++/Rust/etc.


1. DIRECTORY LAYOUT
-------------------

Data is sharded:

    BASE_DIR / SYMBOL / YYYY / MM / {data.quantdev, index.quantdev}

Example (BTCUSDT):

    data/BTCUSDT/2025/11/data.quantdev
    data/BTCUSDT/2025/11/index.quantdev


2. DATA FILE: data.quantdev
---------------------------

The data file is an *append-only sequence of compressed day-blobs*.

Each blob:

    [compressed bytes] = zstd.compress(AGG3_DAY_BLOB)

Where:

    AGG3_DAY_BLOB = [AGG3_DAY_HEADER (48 bytes)] + [N * AGG3_ROW (48 bytes)]

Compression:
    - Algorithm: Zstandard (zstd)
    - Level:     stored in the header (zstd_level), typically 3

Structure of AGG3_DAY_HEADER (48 bytes)
---------------------------------------

C-style layout (all little endian):

    struct Agg3DayHeader {
        char   magic[4];     // "AGG3"
        uint8  version;      // 1
        uint8  day;          // 1..31 (calendar day in month)
        uint16 zstd_level;   // compression level used for this blob
        uint64 row_count;    // number of rows following this header
        int64  min_ts_ms;    // minimum timestamp (ms since Unix epoch)
        int64  max_ts_ms;    // maximum timestamp (ms since Unix epoch)
        uint8  _pad[16];     // reserved, zero; total size = 48 bytes
    };

Binary layout / offsets:

    Offset  Size  Type       Field
    -----------------------------------------
    0       4     char[4]    magic = "AGG3"
    4       1     uint8      version
    5       1     uint8      day
    6       2     uint16     zstd_level
    8       8     uint64     row_count
    16      8     int64      min_ts_ms
    24      8     int64      max_ts_ms
    32      16    padding    reserved (zero)

Struct format string (Python `struct`):

    "<4sBBHQqq16x"


3. ROW FORMAT: AGG3_ROW (48 bytes)
----------------------------------

Each trade aggregation row is fixed-width, 48 bytes, 8-byte aligned, little-endian.

Scaling:

    - price_scaled = round(price * PX_SCALE)
    - qty_scaled   = round(quantity * QT_SCALE)

Where:

    PX_SCALE = 100_000_000  // 1e8, 8 decimal places
    QT_SCALE = 100_000_000  // 1e8, 8 decimal places

C-style layout:

    struct Agg3Row {
        uint64 trade_id;       // Binance agg_trade_id
        uint64 px_scaled;      // round(price * 1e8)
        uint64 qty_scaled;     // round(quantity * 1e8)
        uint64 first_trade_id; // first_trade_id in this agg batch
        uint32 trade_count;    // number of underlying trades = last_id - first_id + 1, clamped to 0xFFFFFFFF
        uint16 flags;          // bit flags (see below)
        int64  ts_ms;          // event timestamp (ms since Unix epoch)
        // 2 bytes padding (to keep ts_ms 8-byte aligned)
    };

Binary layout / offsets:

    Offset  Size  Type       Field
    ----------------------------------------------
    0       8     uint64     trade_id
    8       8     uint64     px_scaled
    16      8     uint64     qty_scaled
    24      8     uint64     first_trade_id
    32      4     uint32     trade_count
    36      2     uint16     flags
    38      2     padding    unused (alignment)
    40      8     int64      ts_ms
    ----------------------------------------------
    TOTAL: 48 bytes

Struct format string (Python `struct`):

    "<QQQQIHq2x"

Flags:

    FLAG_IS_BUYER_MAKER = 1 << 0

    if (flags & FLAG_IS_BUYER_MAKER) != 0:
        is_buyer_maker = True
    else:
        is_buyer_maker = False


4. INDEX FILE: index.quantdev
-----------------------------

The index file maps (year, month, day) to a compressed day-blob in the
corresponding data.quantdev.

Two layouts exist:

    - v0 (legacy): no header, rows are 18 bytes each: "<HQQ"
    - v1 (current): 16-byte header + 26-byte rows: "<HQQQ"

New writers create only v1, but readers SHOULD support v0 for backwards compatibility.

4.1 Index v1 Header (16 bytes)
------------------------------

C-style layout:

    struct IndexHeaderV1 {
        char   magic[4];    // "QIDX"
        uint32 version;     // 1
        uint64 record_count;// number of index rows (v1) appended
    };

Binary layout:

    Offset  Size  Type       Field
    -----------------------------------
    0       4     char[4]    magic = "QIDX"
    4       4     uint32     version = 1
    8       8     uint64     record_count
    -----------------------------------
    TOTAL: 16 bytes

Struct format string:

    "<4sIQ"


4.2 Index v1 Row (26 bytes)
---------------------------

Each row describes a single day’s compressed blob inside data.quantdev.

C-style layout:

    struct IndexRowV1 {
        uint16 day;           // 1..31
        uint64 offset;        // byte offset in data.quantdev
        uint64 length;        // compressed length in bytes
        uint64 checksum;      // 64-bit checksum of the *uncompressed* AGG3_DAY_BLOB
    };

Binary layout:

    Offset  Size  Type       Field
    -----------------------------------
    0       2     uint16     day
    2       8     uint64     offset
    10      8     uint64     length
    18      8     uint64     checksum
    -----------------------------------
    TOTAL: 26 bytes

Struct format string:

    "<HQQQ"

Checksum:

    - Algorithm: Blake2b truncated to 64 bits.
    - Computed over the UNCOMPRESSED day blob:

          checksum = blake2b(AGG3_DAY_BLOB, digest_size=8)

    - This means to verify integrity, a reader must:
        1) read compressed bytes
        2) decompress to get AGG3_DAY_BLOB
        3) hash the blob and compare to `checksum`


4.3 Index v0 Row (Legacy, 18 bytes)
-----------------------------------

No header, file is just a sequence of rows:

    struct IndexRowV0 {
        uint16 day;           // 1..31
        uint64 offset;        // byte offset in data.quantdev
        uint64 length;        // compressed length in bytes
    };

Binary layout:

    Offset  Size  Type       Field
    -----------------------------------
    0       2     uint16     day
    2       8     uint64     offset
    10      8     uint64     length
    -----------------------------------
    TOTAL: 18 bytes

Struct format string:

    "<HQQ"

Detection rule:

    - If index.quantdev is at least 16 bytes and starts with magic "QIDX" and version 1:
        → treat as v1.
    - Otherwise:
        → treat file as legacy v0 (no header, rows "<HQQ").


5. CSV SOURCE FORMAT (BINANCE UM aggTrades)
-------------------------------------------

The AGG3 rows are derived from Binance `aggTrades` CSV with header:

    agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker

Example row:

    2907604449,108253.8,0.011,6764565323,6764565324,1761091200007,false

Field mapping (per row):

    trade_id       = int(agg_trade_id)
    price          = float(price)
    quantity       = float(quantity)
    first_trade_id = int(first_trade_id)
    last_trade_id  = int(last_trade_id)
    ts_ms          = int(transact_time)
    is_buyer_maker = (is_buyer_maker == "true" / "1" / "t", case-insensitive)

Derived fields:

    trade_count = last_trade_id - first_trade_id + 1
    if trade_count <= 0:
        row is discarded
    if trade_count > 0xFFFFFFFF:
        trade_count = 0xFFFFFFFF   // defensive clamp, should never happen in practice

    px_scaled = round(price    * PX_SCALE)
    qty_scaled= round(quantity * QT_SCALE)

    flags = 0
    if is_buyer_maker:
        flags |= FLAG_IS_BUYER_MAKER


6. READER ALGORITHM (HIGH LEVEL)
--------------------------------

To read all rows for a given (symbol, year, month, day):

    1) Compute paths:

           dir   = BASE_DIR / SYMBOL / YYYY / MM
           data  = dir / "data.quantdev"
           index = dir / "index.quantdev"

       If either file is missing → no data for this month/day.

    2) Open index.quantdev and detect layout:

           - If size >= 16 and header.magic == "QIDX" and header.version == 1:
                 layout = v1
                 row_struct = IndexRowV1 ("<HQQQ")
                 row_size   = 26
                 start_offset = 16
           - Else:
                 layout = v0
                 row_struct = IndexRowV0 ("<HQQ")
                 row_size   = 18
                 start_offset = 0

    3) Scan index rows until you find the requested `day`:

           seek(index, start_offset)
           while read(row_size) == row_size:
               parse day, offset, length (, checksum)
               if day == requested_day:
                   break

       If no matching row → no data for that day.

       Also verify: (offset + length) <= size_of(data.quantdev).
       If not, treat as corrupt or missing.

    4) Load compressed blob:

           open data.quantdev
           seek(offset)
           read `length` bytes → compressed_block

    5) Decompress with zstd:

           AGG3_DAY_BLOB = zstd.decompress(compressed_block)

       (In Python, using "compression.zstd.decompress" in 3.14+.)

    6) Integrity check (for v1 index):

           recomputed = blake2b(AGG3_DAY_BLOB, digest_size=8)
           if recomputed != checksum:
               treat as corrupt

    7) Parse header:

           if len(AGG3_DAY_BLOB) < 48:
               corrupt

           read first 48 bytes as Agg3DayHeader:

               magic, ver, day_hdr, zstd_level, row_count, min_ts, max_ts

           conditions:
               magic == "AGG3"
               ver   == 1
               day_hdr == requested_day
               len(AGG3_DAY_BLOB) == 48 + row_count * 48

           if not, treat as corrupt.

    8) Parse rows:

           payload = AGG3_DAY_BLOB[48:]
           for i in 0 .. row_count-1:
               row_bytes = payload[i*48 : (i+1)*48]
               parse with Agg3Row struct
               price    = px_scaled / PX_SCALE
               quantity = qty_scaled / QT_SCALE
               is_buyer_maker = bool(flags & FLAG_IS_BUYER_MAKER)

           Emit rows in whatever structure your language prefers.


7. QUICK PYTHON REFERENCE READER
--------------------------------

Minimal Python 3.14t snippet to read a single day, assuming:

    - "compression.zstd" is available (PEP 784 name).
    - You only need v1 index; v0 support is trivial to add.

This is *reference-style* code, not a full library:

    import os, struct
    import compression.zstd as zstd

    PX_SCALE = 100_000_000
    QT_SCALE = 100_000_000

    AGG_ROW_STRUCT = struct.Struct("<QQQQIHq2x")
    AGG_HDR_STRUCT = struct.Struct("<4sBBHQqq16x")
    INDEX_HDR_STRUCT = struct.Struct("<4sIQ")
    INDEX_ROW_V1 = struct.Struct("<HQQQ")

    def read_day(base_dir, symbol, year, month, day):
        month_dir = os.path.join(base_dir, symbol, f"{year:04d}", f"{month:02d}")
        data_path = os.path.join(month_dir, "data.quantdev")
        index_path = os.path.join(month_dir, "index.quantdev")

        if not (os.path.exists(data_path) and os.path.exists(index_path)):
            return None

        # 1) Read index header
        with open(index_path, "rb") as f:
            hdr = f.read(INDEX_HDR_STRUCT.size)
            magic, ver, count = INDEX_HDR_STRUCT.unpack(hdr)
            if magic != b"QIDX" or ver != 1:
                raise RuntimeError("Unsupported index format for this reference reader")

            # 2) Scan rows
            found = None
            for _ in range(count):
                raw = f.read(INDEX_ROW_V1.size)
                d, off, length, checksum = INDEX_ROW_V1.unpack(raw)
                if d == day:
                    found = (off, length, checksum)
                    break

        if found is None:
            return None

        offset, length, checksum = found

        # 3) Read compressed block
        with open(data_path, "rb") as f:
            f.seek(offset)
            compressed = f.read(length)

        # 4) Decompress
        blob = zstd.decompress(compressed)

        # 5) Parse header
        if len(blob) < AGG_HDR_STRUCT.size:
            raise RuntimeError("Blob too small")
        magic, ver, hdr_day, z_level, row_count, tmin, tmax = AGG_HDR_STRUCT.unpack(blob[:AGG_HDR_STRUCT.size])
        if magic != b"AGG3" or ver != 1 or hdr_day != day:
            raise RuntimeError("Header mismatch")

        payload = blob[AGG_HDR_STRUCT.size:]
        if len(payload) != row_count * AGG_ROW_STRUCT.size:
            raise RuntimeError("Length mismatch")

        rows = []
        mv = memoryview(payload)
        pos = 0
        for _ in range(row_count):
            sl = mv[pos:pos + AGG_ROW_STRUCT.size]
            pos += AGG_ROW_STRUCT.size
            trade_id, px_s, qt_s, first_id, count, flags, ts_ms = AGG_ROW_STRUCT.unpack(sl)
            price = px_s / PX_SCALE
            qty   = qt_s / QT_SCALE
            is_buyer_maker = bool(flags & 1)
            rows.append((trade_id, price, qty, first_id, count, ts_ms, is_buyer_maker))

        return rows

Anyone in any language can implement the same logic from the struct tables and field definitions above.
