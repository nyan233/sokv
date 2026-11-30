//go:build ignore

// Archived pre-B-link implementation; retained during the format migration.
package sokv

type pageType int8
type pageId uint64

const (
	pageTypeBranch pageType = iota + 1
	pageTypeLeaf
	pageTypeBucket
	pageTypeMeta
	pageTypeOverflow
)

const (
	treeM    = 128
	pageSize = 1024 * 8 // 8KB
)

type pageKey struct {
	pointer uint32
	length  uint32
}

type pageKeyValue struct {
	pointer  uint32
	keyLen   uint32
	valueLen uint32
}

type pageBranchDisk struct {
	// @ref: pageType
	typ       pageType
	pageId    pageId
	checksum  uint32
	overflow  [8]pageId
	size      uint32
	rightLink pageId
	highKey   pageKey
	kslot     [treeM]pageKey
	data      []byte
}

type pageBucketDisk struct {
	// @ref: pageType
	typ      pageType
	pageId   pageId
	checksum uint32
	overflow [8]pageId
	kvCount  uint16
	kvslow   []pageKeyValue
}

type bucketKeyValue struct {
	key []byte
	val pageId
}

type pageBucket struct {
	disk *pageBucketDisk
	kvs  []bucketKeyValue
}

type pageMetaDisk struct {
	// @ref: pageType
	typ           pageType
	pageId        pageId
	checksum      uint32
	root          pageId
	maxCommitTxId [16]byte
	maxTxId       [16]byte
	allocPages    uint64
	freePages     uint64
}

type pageOverflowDisk struct {
	typ      pageType
	pageId   pageId
	checksum uint32
	overflow [8]pageId
	size     uint32
	data     []byte
}

type pageLeafDisk struct {
	typ       pageType
	pageId    pageId
	checksum  uint32
	overflow  [8]pageId
	size      uint32
	leftLink  pageId
	rightLink pageId
	kvslot    [treeM]pageKeyValue
	data      []byte
}
