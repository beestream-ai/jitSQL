# Copyright (c) 2026 Beestream Ltd.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Writes the Parquet DECIMAL tables that DecimalTest reads: every physical type a DECIMAL may have.

Run from this directory with the pyarrow Python package: python generate.py
"""
from decimal import Decimal
import os

import pyarrow as pa
import pyarrow.parquet as pq

N = 5000


def dec(unscaled, scale):
    return None if unscaled is None else Decimal(unscaled).scaleb(-scale)


def rows(lo, hi):
    ks = list(range(lo, hi))
    return {
        "k": pa.array(ks, pa.int32()),
        # INT32 (precision 7), negatives included
        "a": pa.array([dec((k * 37) % 200000 - 100000, 2) for k in ks], pa.decimal128(7, 2)),
        # INT64 (precision 15)
        "b": pa.array([dec((k * 123456789) % 10**13 - 5 * 10**12, 2) for k in ks], pa.decimal128(15, 2)),
        # FIXED_LEN_BYTE_ARRAY (precision 20), values near the 64-bit limit
        "c": pa.array([dec((k - N // 2) * 10**15 + 7, 2) for k in ks], pa.decimal128(20, 2)),
        # Stored at scale 4, declared at scale 2: every value exact at scale 2
        "f": pa.array([dec(((k * 3) - 7000) * 100, 4) for k in ks], pa.decimal128(15, 4)),
        # Nullable, INT64
        "nb": pa.array([None if k % 9 == 0 else dec(k - 2500, 2) for k in ks], pa.decimal128(15, 2)),
    }


os.makedirs("d", exist_ok=True)
opts = dict(row_group_size=1500, store_decimal_as_integer=True, use_dictionary=["a", "nb"])
pq.write_table(pa.table(rows(0, 3000)), "d/part-0.parquet", **opts)
pq.write_table(pa.table(rows(3000, N)), "d/part-1.parquet", data_page_version="2.0", **opts)

os.makedirs("bad", exist_ok=True)
bad = rows(0, 100)
f = [dec(((k * 3) - 7000) * 100, 4) for k in range(100)]
f[42] = Decimal("1.2345")
bad["f"] = pa.array(f, pa.decimal128(15, 4))
pq.write_table(pa.table(bad), "bad/part-0.parquet", store_decimal_as_integer=True)
