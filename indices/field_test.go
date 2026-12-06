//nolint:testifylint
package indices

import (
	"math"
	"reflect"
	"testing"
	"time"
	"unsafe"

	"github.com/stretchr/testify/require"

	"github.com/outofforest/memdb"
)

const (
	abc = "ABC"
	def = "DEF"
)

type o struct {
	ID     memdb.ID
	Value1 uint64
	Value2 subO1
	Value3 subO2
	Value4 string
}

type subO1 struct {
	Value1 uint64
	Value2 subO2
	Value3 string
}

type subO2 struct {
	ValueBool   bool
	ValueString string
	ValueTime   time.Time
	ValueInt8   int8
	ValueInt16  int16
	ValueInt32  int32
	ValueInt64  int64
	ValueUint8  uint8
	ValueUint16 uint16
	ValueUint32 uint32
	ValueUint64 uint64
	ValueID     memdb.ID
	Value1      string
	Value2      int16
	Value3      uint8
}

func TestFieldIndexType(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	var v o

	i := NewFieldIndex(&v, &v.Value1)

	requireT.Equal(reflect.TypeFor[o](), i.Type())
}

func TestFieldIndexOffset(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{
		Value1: 1,
		Value2: subO1{
			Value1: 2,
			Value2: subO2{
				Value1: abc,
				Value2: 2,
				Value3: 3,
			},
			Value3: def,
		},
		Value3: subO2{
			Value1: "GHI",
			Value2: 5,
			Value3: 6,
		},
		Value4: "JKM",
	}

	i := NewFieldIndex(v, &v.Value1)
	requireT.NotZero(i.ID())
	requireT.EqualValues(0x10, i.Schema().Indexer.(*uint64Indexer).offset)

	i = NewFieldIndex(v, &v.Value2.Value1)
	requireT.Equal(uintptr(0x18), i.Schema().Indexer.(*uint64Indexer).offset)

	i = NewFieldIndex(v, &v.Value2.Value2.Value1)
	requireT.Equal(uintptr(0x80), i.Schema().Indexer.(*stringIndexer).offset)

	i = NewFieldIndex(v, &v.Value2.Value2.Value2)
	requireT.Equal(uintptr(0x90), i.Schema().Indexer.(*int16Indexer).offset)

	i = NewFieldIndex(v, &v.Value2.Value2.Value3)
	requireT.Equal(uintptr(0x92), i.Schema().Indexer.(*uint8Indexer).offset)

	i = NewFieldIndex(v, &v.Value2.Value3)
	requireT.Equal(uintptr(0x98), i.Schema().Indexer.(*stringIndexer).offset)

	i = NewFieldIndex(v, &v.Value3.Value1)
	requireT.Equal(uintptr(0x108), i.Schema().Indexer.(*stringIndexer).offset)

	i = NewFieldIndex(v, &v.Value3.Value2)
	requireT.Equal(uintptr(0x118), i.Schema().Indexer.(*int16Indexer).offset)

	i = NewFieldIndex(v, &v.Value3.Value3)
	requireT.Equal(uintptr(0x11a), i.Schema().Indexer.(*uint8Indexer).offset)

	i = NewFieldIndex(v, &v.Value4)
	requireT.Equal(uintptr(0x120), i.Schema().Indexer.(*stringIndexer).offset)
}

func TestIndexerOffset0(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &subO2{}

	index := NewFieldIndex(v, &v.ValueBool)
	indexer := index.Schema().Indexer.(*boolIndexer)

	v.ValueBool = false
	verify(requireT, indexer, []byte{0x00}, v, v.ValueBool)

	v.ValueBool = true
	verify(requireT, indexer, []byte{0x01}, v, v.ValueBool)
}

func TestBoolIndexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueBool)
	requireT.False(index.Schema().Unique)
	indexer := index.Schema().Indexer.(*boolIndexer)

	v.Value2.Value2.ValueBool = false
	verify(requireT, indexer, []byte{0x00}, v, v.Value2.Value2.ValueBool)

	v.Value2.Value2.ValueBool = true
	verify(requireT, indexer, []byte{0x01}, v, v.Value2.Value2.ValueBool)
}

func TestStringIndexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueString)
	indexer := index.Schema().Indexer.(*stringIndexer)

	v.Value2.Value2.ValueString = ""
	verify(requireT, indexer, []byte{0x00}, v, v.Value2.Value2.ValueString)

	v.Value2.Value2.ValueString = abc
	verify(requireT, indexer, []byte{0x41, 0x42, 0x43, 0x00}, v, v.Value2.Value2.ValueString)
}

func TestPrefixIndexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, Prefixed(&v.Value2.Value2.ValueString))
	indexer := index.Schema().Indexer.(*prefixIndexer)

	v.Value2.Value2.ValueString = ""
	requireT.Zero(indexer.SizeFromArg(""))
	requireT.EqualValues(1, indexer.SizeFromObject(unsafe.Pointer(v)))
	b := make([]byte, 1)
	indexer.FromObject(b, unsafe.Pointer(v))
	requireT.Equal([]byte{0x00}, b)

	v.Value2.Value2.ValueString = abc
	requireT.EqualValues(3, indexer.SizeFromArg(abc))
	requireT.EqualValues(4, indexer.SizeFromObject(unsafe.Pointer(v)))
	b = make([]byte, 4)
	requireT.EqualValues(4, indexer.FromObject(b, unsafe.Pointer(v)))
	requireT.Equal([]byte{0x41, 0x42, 0x43, 0x00}, b)
	b = make([]byte, 3)
	requireT.EqualValues(3, indexer.FromArg(b, abc))
	requireT.Equal([]byte{0x41, 0x42, 0x43}, b)
}

func TestTimeIndexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueTime)
	indexer := index.Schema().Indexer.(*timeIndexer)

	v.Value2.Value2.ValueTime = time.Time{}
	verify(requireT, indexer, []byte{0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
		v, v.Value2.Value2.ValueTime)

	v.Value2.Value2.ValueTime = time.Date(2024, 1, 1, 1, 1, 1, 99999, time.UTC)
	verify(requireT, indexer, []byte{0x80, 0x0, 0x0, 0xe, 0xdd, 0x24, 0x5, 0xcd, 0x0, 0x1, 0x86, 0x9f},
		v, v.Value2.Value2.ValueTime)

	v.Value2.Value2.ValueTime = time.Date(-1, 1, 1, 1, 1, 1, 99999, time.UTC)
	verify(requireT, indexer, []byte{0x7f, 0xff, 0xff, 0xff, 0xfc, 0x3c, 0x55, 0xcd, 0x0, 0x1, 0x86, 0x9f},
		v, v.Value2.Value2.ValueTime)
}

func TestInt8Indexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueInt8)
	indexer := index.Schema().Indexer.(*int8Indexer)

	v.Value2.Value2.ValueInt8 = 0
	verify(requireT, indexer, []byte{0x80}, v, v.Value2.Value2.ValueInt8)

	v.Value2.Value2.ValueInt8 = 127
	verify(requireT, indexer, []byte{0xff}, v, v.Value2.Value2.ValueInt8)

	v.Value2.Value2.ValueInt8 = -128
	verify(requireT, indexer, []byte{0x00}, v, v.Value2.Value2.ValueInt8)
}

func TestInt16Indexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueInt16)
	indexer := index.Schema().Indexer.(*int16Indexer)

	v.Value2.Value2.ValueInt16 = 0
	verify(requireT, indexer, []byte{0x80, 0x00}, v, v.Value2.Value2.ValueInt16)

	v.Value2.Value2.ValueInt16 = 30000
	verify(requireT, indexer, []byte{0xf5, 0x30}, v, v.Value2.Value2.ValueInt16)

	v.Value2.Value2.ValueInt16 = -30000
	verify(requireT, indexer, []byte{0x0a, 0xd0}, v, v.Value2.Value2.ValueInt16)
}

func TestInt32Indexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueInt32)
	indexer := index.Schema().Indexer.(*int32Indexer)

	v.Value2.Value2.ValueInt32 = 0
	verify(requireT, indexer, []byte{0x80, 0x00, 0x00, 0x00}, v, v.Value2.Value2.ValueInt32)

	v.Value2.Value2.ValueInt32 = 300000000
	verify(requireT, indexer, []byte{0x91, 0xe1, 0xa3, 0x0}, v, v.Value2.Value2.ValueInt32)

	v.Value2.Value2.ValueInt32 = -300000000
	verify(requireT, indexer, []byte{0x6e, 0x1e, 0x5d, 0x0}, v, v.Value2.Value2.ValueInt32)
}

func TestInt64Indexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueInt64)
	indexer := index.Schema().Indexer.(*int64Indexer)

	v.Value2.Value2.ValueInt64 = 0
	verify(requireT, indexer, []byte{0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, v, v.Value2.Value2.ValueInt64)

	v.Value2.Value2.ValueInt64 = 3000000000000000000
	verify(requireT, indexer, []byte{0xa9, 0xa2, 0x24, 0x1a, 0xf6, 0x2c, 0x0, 0x0}, v, v.Value2.Value2.ValueInt64)

	v.Value2.Value2.ValueInt64 = -3000000000000000000
	verify(requireT, indexer, []byte{0x56, 0x5d, 0xdb, 0xe5, 0x9, 0xd4, 0x0, 0x0}, v, v.Value2.Value2.ValueInt64)
}

func TestUInt8Indexer(t *testing.T) {
	t.Parallel()

	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueUint8)
	indexer := index.Schema().Indexer.(*uint8Indexer)

	v.Value2.Value2.ValueUint8 = 0
	verify(requireT, indexer, []byte{0x00}, v, v.Value2.Value2.ValueUint8)

	v.Value2.Value2.ValueUint8 = math.MaxUint8
	verify(requireT, indexer, []byte{0xff}, v, v.Value2.Value2.ValueUint8)
}

func TestUInt16Indexer(t *testing.T) {
	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueUint16)
	indexer := index.Schema().Indexer.(*uint16Indexer)

	v.Value2.Value2.ValueUint16 = 0
	verify(requireT, indexer, []byte{0x00, 0x00}, v, v.Value2.Value2.ValueUint16)

	v.Value2.Value2.ValueUint16 = math.MaxUint16
	verify(requireT, indexer, []byte{0xff, 0xff}, v, v.Value2.Value2.ValueUint16)
}

func TestUInt32Indexer(t *testing.T) {
	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueUint32)
	indexer := index.Schema().Indexer.(*uint32Indexer)

	v.Value2.Value2.ValueUint32 = 0
	verify(requireT, indexer, []byte{0x00, 0x00, 0x00, 0x00}, v, v.Value2.Value2.ValueUint32)

	v.Value2.Value2.ValueUint32 = math.MaxUint32
	verify(requireT, indexer, []byte{0xff, 0xff, 0xff, 0xff}, v, v.Value2.Value2.ValueUint32)
}

func TestUInt64Indexer(t *testing.T) {
	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueUint64)
	indexer := index.Schema().Indexer.(*uint64Indexer)

	v.Value2.Value2.ValueUint64 = 0
	verify(requireT, indexer, []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, v, v.Value2.Value2.ValueUint64)

	v.Value2.Value2.ValueUint64 = math.MaxUint64
	verify(requireT, indexer, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, v, v.Value2.Value2.ValueUint64)
}

func TestIDIndexer(t *testing.T) {
	requireT := require.New(t)
	v := &o{}

	index := NewFieldIndex(v, &v.Value2.Value2.ValueID)
	indexer := index.Schema().Indexer.(*idIndexer)

	v.Value2.Value2.ValueID = memdb.ID{}
	verify(requireT, indexer, []byte{
		0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
	}, v, v.Value2.Value2.ValueID)

	v.Value2.Value2.ValueID = memdb.ID{0x0, 0x1, 0x2, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xf}
	verify(requireT, indexer, []byte{0x0, 0x1, 0x2, 0x3, 0x4, 0x5, 0x6, 0x7, 0x8, 0x9, 0xa, 0xb, 0xc, 0xd, 0xe, 0xf},
		v, v.Value2.Value2.ValueID)
}

func TestEntityUpdateWithFieldIndex(t *testing.T) {
	requireT := require.New(t)

	var v o
	index := NewFieldIndex(&v, &v.Value1)

	c := memdb.Config{
		Entities: []reflect.Type{reflect.TypeFor[o]()},
		Indices:  []memdb.Index{index},
	}

	db, err := memdb.NewMemDB(c)
	requireT.NoError(err)
	txn := db.Txn(true)

	eID := memdb.NewID[memdb.ID]()
	e := &o{
		ID:     eID,
		Value1: 1,
	}

	old, err := txn.Insert(0, unsafe.Pointer(e))
	requireT.NoError(err)
	requireT.Zero(old)
	txn.Commit()

	txn = db.Txn(true)
	e2, err := txn.First(0, memdb.IDIndexID, eID)
	requireT.NoError(err)
	requireT.NotZero(e2)
	requireT.Equal(e, (*o)(e2))

	e3, err := txn.First(0, index.ID(), uint64(1))
	requireT.NoError(err)
	requireT.NotZero(e3)
	requireT.Equal(e2, e3)

	e4 := &o{
		ID:     eID,
		Value1: 2,
	}

	old, err = txn.Insert(0, unsafe.Pointer(e4))
	requireT.NoError(err)
	requireT.NotZero(old)
	requireT.Equal(e, (*o)(old))
	txn.Commit()

	txn = db.Txn(false)
	e2, err = txn.First(0, memdb.IDIndexID, eID)
	requireT.NoError(err)
	requireT.NotZero(e2)
	requireT.Equal(e4, (*o)(e2))

	e3, err = txn.First(0, index.ID(), uint64(2))
	requireT.NoError(err)
	requireT.NotZero(e3)
	requireT.Equal(e2, e3)

	e3, err = txn.First(0, index.ID(), uint64(1))
	requireT.NoError(err)
	requireT.Zero(e3)
}

func TestEntityDeleteWithFieldIndex(t *testing.T) {
	requireT := require.New(t)

	var v o
	index := NewFieldIndex(&v, &v.Value1)

	c := memdb.Config{
		Entities: []reflect.Type{reflect.TypeFor[o]()},
		Indices:  []memdb.Index{index},
	}

	db, err := memdb.NewMemDB(c)
	requireT.NoError(err)
	txn := db.Txn(true)

	eID := memdb.NewID[memdb.ID]()
	e := &o{
		ID:     eID,
		Value1: 1,
	}

	old, err := txn.Insert(0, unsafe.Pointer(e))
	requireT.NoError(err)
	requireT.Zero(old)
	txn.Commit()

	txn = db.Txn(true)
	e2, err := txn.First(0, memdb.IDIndexID, eID)
	requireT.NoError(err)
	requireT.NotZero(e2)
	requireT.Equal(e, (*o)(e2))

	e3, err := txn.First(0, index.ID(), uint64(1))
	requireT.NoError(err)
	requireT.NotZero(e3)
	requireT.Equal(e2, e3)

	old, err = txn.Delete(0, unsafe.Pointer(e))
	requireT.NoError(err)
	requireT.NotZero(old)
	requireT.Equal(e, (*o)(old))
	txn.Commit()

	txn = db.Txn(false)
	e2, err = txn.First(0, memdb.IDIndexID, eID)
	requireT.NoError(err)
	requireT.Zero(e2)

	e3, err = txn.First(0, index.ID(), uint64(1))
	requireT.NoError(err)
	requireT.Zero(e3)
}

type verifyPart struct {
	o any
}

type verifyMissing struct {
	o any
}

func verify(
	requireT *require.Assertions,
	indexer memdb.ArgSerializerIndexer,
	expected []byte,
	o any, arg any,
) {
	size := indexer.SizeFromArg(arg)
	requireT.EqualValues(len(expected), size)
	b := make([]byte, size)
	requireT.Equal(size, indexer.FromArg(b, arg))
	requireT.Equal(expected, b)

	switch v := o.(type) {
	case verifyPart:
		size2 := indexer.SizeFromObject(reflect.ValueOf(v.o).UnsafePointer())
		requireT.Greater(size2, size)
		b := make([]byte, size2)
		requireT.Equal(size2, indexer.FromObject(b, reflect.ValueOf(v.o).UnsafePointer()))
		requireT.Equal(expected, b[:size])
	case verifyMissing:
		requireT.Zero(indexer.SizeFromObject(reflect.ValueOf(v.o).UnsafePointer()))
	default:
		size2 := indexer.SizeFromObject(reflect.ValueOf(o).UnsafePointer())
		requireT.Equal(size, size2)
		b := make([]byte, size)
		requireT.Equal(size, indexer.FromObject(b, reflect.ValueOf(o).UnsafePointer()))
		requireT.Equal(expected, b)
	}
}

func verifyObject(
	requireT *require.Assertions,
	indexer memdb.Indexer,
	expected []byte,
	o any,
) {
	switch v := o.(type) {
	case verifyPart:
		size := indexer.SizeFromObject(reflect.ValueOf(v.o).UnsafePointer())
		b := make([]byte, size)
		requireT.Equal(size, indexer.FromObject(b, reflect.ValueOf(v.o).UnsafePointer()))
		requireT.Equal(expected, b[:len(expected)])
	case verifyMissing:
		requireT.Zero(indexer.SizeFromObject(reflect.ValueOf(v.o).UnsafePointer()))
	default:
		size := indexer.SizeFromObject(reflect.ValueOf(o).UnsafePointer())
		b := make([]byte, size)
		requireT.Equal(size, indexer.FromObject(b, reflect.ValueOf(o).UnsafePointer()))
		requireT.Equal(expected, b)
	}
}
