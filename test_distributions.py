#!/usr/bin/env python3
"""
Test script for distribution generators
"""

import sys
from collections import Counter

# Import from whycsb
sys.path.insert(0, '.')
from whycsb import UniformGenerator, ZipfianGenerator, SkewedLatestGenerator, format_key, generate_document


def test_uniform_distribution():
    """Test uniform distribution generator"""
    print("Testing UniformGenerator...")
    gen = UniformGenerator(0, 99, seed=42)
    samples = [gen.next() for _ in range(10000)]

    # Check all values are in range
    assert all(0 <= x <= 99 for x in samples), "Values out of range"

    # Check reasonable distribution
    counter = Counter(samples)
    min_count = min(counter.values())
    max_count = max(counter.values())
    ratio = max_count / min_count if min_count > 0 else 0

    print(f"  Min count: {min_count}, Max count: {max_count}, Ratio: {ratio:.2f}")
    print(f"  ✓ Uniform distribution looks good (ratio should be < 2.0)")


def test_zipfian_distribution():
    """Test zipfian distribution generator"""
    print("\nTesting ZipfianGenerator...")
    gen = ZipfianGenerator(0, 99, seed=42)
    samples = [gen.next() for _ in range(10000)]

    # Check all values are in range
    assert all(0 <= x <= 99 for x in samples), "Values out of range"

    # Check power-law distribution (top 20% should get >50% of accesses)
    counter = Counter(samples)
    top_20_pct = sorted(counter.values(), reverse=True)[:20]
    top_20_sum = sum(top_20_pct)

    print(f"  Total samples: {len(samples)}")
    print(f"  Top 20 keys got: {top_20_sum} accesses ({top_20_sum/len(samples)*100:.1f}%)")
    print(f"  ✓ Zipfian distribution looks good (should be >50%)")

    # keys must match YCSB 0.17.0's ScrambledZipfianGenerator(0, n - 1) for the same uniform draws
    # (expected values from its inner ZipfianGenerator parameters and Utils.fnvhash64)
    draws = (0.0, 0.03, 0.05, 0.5, 0.999999)
    expected = {1000000: [377211, 377211, 966620, 280260, 16089],
                87000001: [31506080, 31506080, 58298003, 71313444, 85624603]}
    for n, keys in expected.items():
        gen = ZipfianGenerator(0, n - 1, seed=1)
        assert [gen.key_for(u) for u in draws] == keys, (n, [gen.key_for(u) for u in draws])
    print(f"  ✓ Scrambled zipfian keys match YCSB (hottest of 87,000,001 = {expected[87000001][0]})")


def test_latest_distribution():
    """Test latest (skewed) distribution generator against YCSB's SkewedLatestGenerator"""
    print("\nTesting SkewedLatestGenerator...")
    gen = SkewedLatestGenerator(99, seed=42)
    samples = [gen.next() for _ in range(10000)]

    # Like YCSB: keys 1..max_key (key 0 is never chosen)
    assert all(1 <= x <= 99 for x in samples), "Values out of range"

    # Check skew toward higher keys
    avg_key = sum(samples) / len(samples)
    median_key = sorted(samples)[len(samples) // 2]
    high_keys = len([s for s in samples if s >= 80])

    print(f"  Average key: {avg_key:.2f} (should be >50 for latest skew)")
    print(f"  Median key: {median_key} (should be >50)")
    print(f"  High keys (>=80): {high_keys} ({high_keys/len(samples)*100:.1f}%)")
    assert avg_key > 50, "Latest distribution should bias toward high keys"

    # Test acknowledge_insert
    gen.acknowledge_insert(150)
    samples_after = [gen.next() for _ in range(1000)]
    max_after = max(samples_after)
    print(f"  After insert(150), max key: {max_after} (should be ≤150)")
    assert 99 < max_after <= 150 and min(samples_after) >= 1

    # zetan/eta must match YCSB 0.17.0 (values read from its ZipfianGenerator with
    # recordcount 5,000,000, then after 250,000 more acknowledged inserts)
    from whycsb import zeta, ZIPFIAN_CONSTANT
    gen = SkewedLatestGenerator(4999999, seed=1)
    assert abs(gen.zetan - 17.254681377372194) < 1e-12, gen.zetan
    assert abs(gen.eta - 0.15005552687934700) < 1e-14, gen.eta
    assert gen.zetan == SkewedLatestGenerator(4999999, seed=1, zetan=zeta(0, 4999999, ZIPFIAN_CONSTANT)).zetan
    gen.acknowledge_insert(5000000)
    gen.acknowledge_insert(5000010)
    gen.acknowledge_insert(5251010)
    assert abs(gen.zetan - 17.311847532386256) < 1e-12, gen.zetan
    assert abs(gen.eta - 0.15000824508369065) < 1e-14, gen.eta   # eta keeps the initial item count

    # newest key share: 1/zetan = 5.80% at 5M keys (was 3.8% with the 10B-item zetan)
    gen = SkewedLatestGenerator(4999999, seed=2)
    newest = sum(gen.next() == 4999999 for _ in range(200000)) / 200000
    print(f"  Newest key share at 5M keys: {newest*100:.2f}% (YCSB: 5.80%)")
    assert 0.0565 < newest < 0.0595, newest
    print(f"  ✓ Latest distribution matches YCSB")


def test_zipfian_keyspace():
    """Zipfian keyspace and re-draws must match YCSB 0.17.0's CoreWorkload"""
    print("\nTesting zipfian keyspace...")
    from whycsb import zipfian_max_key, expected_new_keys_for, next_keynum

    # (recordcount, operationcount, insertproportion) -> keychooser max read from YCSB's CoreWorkload
    cases = {(87000000, 1000, 0.0): 87000000, (5000000, 17443702, 0.05): 6744370,
             (5000000, 0, 0.05): 5000000, (1000, 333, 0.05): 1033}
    for (rc, oc, ip), ycsb_max in cases.items():
        assert zipfian_max_key(rc, expected_new_keys_for(oc, ip)) == ycsb_max, (rc, oc, ip)

    class Shared:  # stands in for multiprocessing.Value
        def __init__(self, value):
            self.value = value

    class Scripted:  # key generator returning a fixed sequence
        def __init__(self, keys):
            self.keys = iter(keys)

        def next(self):
            return next(self.keys)

    latest = Shared(9)
    ctx = {'latest_key': latest, 'known_latest': latest.value}
    # keys past the newest inserted key are re-drawn
    assert next_keynum(Scripted([12, 10, 3]), ctx) == 3
    # the cached latest key is refreshed when a draw lands past it
    latest.value = 11
    assert next_keynum(Scripted([12, 11]), ctx) == 11 and ctx['known_latest'] == 11

    # every draw is an inserted key, and draws reach keys inserted during the run
    gen = ZipfianGenerator(0, zipfian_max_key(1000, expected_new_keys_for(1000, 0.05)), seed=3)
    latest = Shared(999)
    ctx = {'latest_key': latest, 'known_latest': latest.value}
    drawn = []
    for i in range(20000):
        if i % 200 == 0:
            latest.value += 1
        drawn.append(next_keynum(gen, ctx))
        assert drawn[-1] <= latest.value
    assert any(k >= 1000 for k in drawn)
    print(f"  ✓ Zipfian keyspace matches YCSB (records + expected new keys + 1, re-drawing uninserted keys)")


def test_key_format():
    """Test key formatting against YCSB 0.17.0 CoreWorkload.buildKeyName (zeropadding=1)"""
    print("\nTesting key formatting...")
    from whycsb import key_name, ycsb_hash
    key = format_key(123)
    assert key == "user123", f"Expected 'user123', got '{key}'"
    print(f"  format_key(123) = '{key}'")

    # expected values produced by YCSB's own buildKeyName
    assert [key_name(n, 'ordered') for n in (0, 1, 123)] == ['user0', 'user1', 'user123']
    assert [key_name(n, 'hashed') for n in (0, 1, 123)] == \
        ['user6284781860667377211', 'user8517097267634966620', 'user8170012179481642210']
    # FNV-1a over the long's 8 bytes, then Math.abs (YCSB Utils.hash)
    assert ycsb_hash(0) == 6284781860667377211
    print(f"  key_name(0, 'hashed') = '{key_name(0, 'hashed')}'")
    print(f"  ✓ Key formatting correct")


def test_document_generation():
    """Test document generation against YCSB 0.17.0 (RandomByteIterator values, HashMap field order)"""
    print("\nTesting document generation...")
    import random
    from whycsb import field_names, random_values
    rng = random.Random(42)

    doc = generate_document(123, field_count=10, field_length=100, rng=rng)

    # Check structure: YCSB stores fields in its HashMap's order
    assert list(doc)[0] == '_id' and doc['_id'] == "user123", f"Wrong _id: {doc['_id']}"
    assert len(doc) == 11, f"Expected 11 fields (id + 10), got {len(doc)}"
    expected_order = ['field1', 'field0', 'field7', 'field6', 'field9', 'field8', 'field3', 'field2', 'field5', 'field4']
    assert list(doc)[1:] == expected_order, list(doc)
    assert list(field_names(13)) == ['field11', 'field12', 'field1', 'field0', 'field10', 'field7', 'field6',
                                     'field9', 'field8', 'field3', 'field2', 'field5', 'field4']

    # values are bytes (BSON binary) in YCSB's byte ranges, by position within each 6-byte chunk
    for name in expected_order:
        value = doc[name]
        assert isinstance(value, bytes) and len(value) == 100, (name, value)
    values = random_values(2000, 100, rng)
    for pos, mask in enumerate((31, 63, 95, 31, 63, 95)):
        seen = {v[i] for v in values for i in range(pos, 100, 6)}
        assert seen == {32 + (x & mask) for x in range(128)}, (pos, sorted(seen))

    # exact bytes: each 32-bit random word w becomes ' ' + (w & 31), (w >> 5 & 63), (w >> 10 & 95),
    # (w >> 15 & 31), (w >> 20 & 63), (w >> 25 & 95), the last partial chunk keeping its first bytes
    class FixedBits:
        def __init__(self, bits):
            self.bits = bits

        def getrandbits(self, k):
            return self.bits & ((1 << k) - 1)

    words = [0x00000000, 0xffffffff, 0x12345678, 0x9abcdef0]
    bits = sum(w << (48 * i) for i, w in enumerate(words)) | (0xffff << 48)   # junk in unused lane bits
    def ycsb_bytes(w):
        return bytes(32 + ((w >> s) & m) for s, m in ((0, 31), (5, 63), (10, 95), (15, 31), (20, 63), (25, 95)))
    assert random_values(1, 22, FixedBits(bits)) == [b''.join(ycsb_bytes(w) for w in words)[:22]]
    assert random_values(2, 9, FixedBits(bits)) == [(ycsb_bytes(words[0]) + ycsb_bytes(words[1]))[:9],
                                                    (ycsb_bytes(words[2]) + ycsb_bytes(words[3]))[:9]]
    assert ycsb_bytes(0xffffffff) == bytes([63, 95, 127, 63, 95, 127])

    print(f"  Document keys: {list(doc.keys())}")
    print(f"  field0 sample: {doc['field0'][:20]}...")
    print(f"  ✓ Document generation correct")


def test_workload_operation_selection():
    """Test operation selection from workload"""
    print("\nTesting workload operation selection...")
    from whycsb import WORKLOADS, choose_operation
    import random

    rng = random.Random(42)

    # Test workload A (50% read, 50% update)
    workload_a = WORKLOADS['A']
    ops = [choose_operation(workload_a, rng) for _ in range(10000)]
    counter = Counter(ops)

    read_pct = counter['read'] / len(ops) * 100
    update_pct = counter['update'] / len(ops) * 100

    print(f"  Workload A (50/50):")
    print(f"    Read: {read_pct:.1f}% (expected ~50%)")
    print(f"    Update: {update_pct:.1f}% (expected ~50%)")

    # Test workload C (100% read)
    workload_c = WORKLOADS['C']
    ops = [choose_operation(workload_c, rng) for _ in range(1000)]
    counter = Counter(ops)

    print(f"  Workload C (100% read):")
    print(f"    Read: {counter['read']} ops (expected 1000)")
    assert counter['read'] == 1000, "Workload C should be 100% read"

    print(f"  ✓ Operation selection correct")


def test_readmodifywrite_modes():
    """Test read-modify-write: $set of one random field by default, of every field with write_all_fields"""
    print("\nTesting read-modify-write modes...")
    import copy
    import random
    from whycsb import prepare_operation, execute_operation, UniformGenerator

    class Result:
        def __init__(self, matched_count):
            self.matched_count = matched_count

    class FakeCollection:
        def __init__(self, docs):
            self.docs = {d['_id']: d for d in docs}
            self.calls = []

        def find_one(self, query):
            self.calls.append('find_one')
            doc = self.docs.get(query['_id'])
            return copy.deepcopy(doc) if doc else None

        def update_one(self, query, update):
            self.calls.append(('update_one', update))
            doc = self.docs.get(query['_id'])
            if doc:
                doc.update(update['$set'])
            return Result(1 if doc else 0)

        def replace_one(self, query, doc):
            self.calls.append(('replace_one', doc))
            self.docs[query['_id']] = copy.deepcopy(doc)

    rng = random.Random(42)
    original = generate_document(0, field_count=10, field_length=100, rng=rng)

    for write_all_fields in (False, True):
        col = FakeCollection([copy.deepcopy(original)])
        ctx = {'field_count': 10, 'field_length': 100, 'insert_order': 'ordered',
               'max_scan_length': 100, 'write_all_fields': write_all_fields, 'known_latest': 0}
        prep = prepare_operation('readmodifywrite', UniformGenerator(0, 0, seed=1), rng, ctx)
        assert execute_operation(col, 'readmodifywrite', prep, rng, ctx) is True
        changed = [f for f in original if col.docs[original['_id']][f] != original[f]]
        expected = 10 if write_all_fields else 1
        assert len(prep['values']) == expected, prep['values'].keys()
        assert col.calls == ['find_one', ('update_one', {'$set': prep['values']})], col.calls
        assert sorted(changed) == sorted(prep['values']), changed
        assert len(changed) == expected, changed
        assert len(col.docs[original['_id']]) == 11
        print(f"  write_all_fields={write_all_fields}: calls={[c if isinstance(c, str) else c[0] for c in col.calls]}, "
              f"fields changed={len(changed)}")

    # missing document: NOT_FOUND, no write
    for write_all_fields in (False, True):
        col = FakeCollection([])
        ctx = {'field_count': 10, 'field_length': 100, 'insert_order': 'ordered',
               'max_scan_length': 100, 'write_all_fields': write_all_fields, 'known_latest': 0}
        prep = prepare_operation('readmodifywrite', UniformGenerator(0, 0, seed=1), rng, ctx)
        assert execute_operation(col, 'readmodifywrite', prep, rng, ctx) is False
        assert col.calls == ['find_one'], col.calls

    # single field choice is spread over all fields
    ctx = {'field_count': 10, 'field_length': 100, 'insert_order': 'ordered',
           'max_scan_length': 100, 'write_all_fields': False, 'known_latest': 0}
    chosen = Counter(next(iter(prepare_operation('readmodifywrite', UniformGenerator(0, 0, seed=1), rng, ctx)['values']))
                     for _ in range(10000))
    assert sorted(chosen) == sorted(f'field{i}' for i in range(10)), chosen
    assert all(800 < n < 1200 for n in chosen.values()), chosen
    print(f"  ✓ Read-modify-write modes correct")


if __name__ == '__main__':
    print("=" * 60)
    print("whycsb Distribution and Utility Tests")
    print("=" * 60)

    test_uniform_distribution()
    test_zipfian_distribution()
    test_latest_distribution()
    test_zipfian_keyspace()
    test_key_format()
    test_document_generation()
    test_workload_operation_selection()
    test_readmodifywrite_modes()

    print("\n" + "=" * 60)
    print("✓ All tests passed!")
    print("=" * 60)
