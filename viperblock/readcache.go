package viperblock

import (
	"container/list"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/mulgadc/viperblock/telemetry"
	"golang.org/x/sys/unix"
)

// Read cache constants. The unit, reserve and margin are fixed in the first release.
const (
	readCacheUnit       = 256 << 10
	readCacheAlign      = 4096
	readCacheFills      = 16
	readCacheReservePct = 15
	readCacheMargin     = 1 << 30
	readCacheMarkStep   = 64 << 20
	readCacheFillPause  = 60 * time.Second
	readCacheFillTime   = 30 * time.Second

	// ReadCacheMarker is the file that identifies a directory as a read cache.
	ReadCacheMarker = ".read-cache"
	// ReadCacheUsage holds a high-water mark of the bytes a read cache holds.
	ReadCacheUsage = ".usage"
)

// ErrReadCacheUnencrypted is returned when a read cache is asked for on an
// unencrypted volume, where no check would catch a corrupt unit.
var ErrReadCacheUnencrypted = errors.New("read cache needs an encrypted volume")

type readCacheEnt struct {
	key  string
	path string
	size int64
	el   *list.Element
}

// readCache keeps units of chunk objects (ciphertext) on local disk. Any local
// error is a miss: the caller then reads the backend.
type readCache struct {
	dir      string
	capBytes int64
	statfs   func(path string) (free, total uint64, err error)

	mu        sync.Mutex
	ents      map[string]*readCacheEnt
	lru       *list.List
	used      int64
	mark      int64
	filling   map[string]struct{}
	ghost     map[string]*list.Element
	ghostL    *list.List
	ghostCap  int
	reserved  int64
	fillsOff  time.Time
	ready     atomic.Bool
	closed    atomic.Bool
	sem       chan struct{}
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
	rebuildFn func() // test hook: runs before the rebuild lists the directory

	hits, misses, fills, fillBytes, fillDrops, admitSkips, evicts, guardStops, aeadDrops atomic.Int64
}

func statfsFree(path string) (free, total uint64, err error) {
	var st unix.Statfs_t
	if err = unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	bs := uint64(st.Bsize) //nolint:gosec // block size is positive
	return st.Bavail * bs, st.Blocks * bs, nil
}

// newReadCache makes the cache directory and its marker and starts the index
// rebuild in the background. Reads miss until the rebuild ends.
func newReadCache(dir string, capBytes int64) (*readCache, error) {
	if dir == "" || capBytes < readCacheUnit {
		return nil, fmt.Errorf("read cache: bad directory %q or cap %d", dir, capBytes)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	if err := os.WriteFile(filepath.Join(dir, ReadCacheMarker), nil, 0o600); err != nil {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &readCache{
		dir: dir, capBytes: capBytes, statfs: statfsFree,
		ents: map[string]*readCacheEnt{}, lru: list.New(), filling: map[string]struct{}{},
		ghost: map[string]*list.Element{}, ghostL: list.New(), ghostCap: int(4 * capBytes / readCacheUnit),
		sem: make(chan struct{}, readCacheFills), ctx: ctx, cancel: cancel,
	}
	return c, nil
}

func (c *readCache) start() {
	c.wg.Go(func() {
		c.rebuild()
		c.ready.Store(true)
	})
}

func unitKey(key string, unit uint32) string { return key + "#" + strconv.FormatUint(uint64(unit), 10) }

func (c *readCache) unitPath(ukey string, size int64) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ukey))
	sub := fmt.Sprintf("%02x", h.Sum32()&0xff)
	return filepath.Join(c.dir, sub, fmt.Sprintf("%s-%d", hex.EncodeToString([]byte(ukey)), size))
}

func alignedBlock(n int) []byte {
	b := make([]byte, n+readCacheAlign)
	off := int(uintptr(unsafe.Pointer(&b[0])) & (readCacheAlign - 1))
	if off != 0 {
		off = readCacheAlign - off
	}
	return b[off : off+n]
}

func padded(n int64) int64 { return (n + readCacheAlign - 1) &^ (readCacheAlign - 1) }

// readUnit returns length bytes at offset inside one unit, or false on a miss.
func (c *readCache) readUnit(ukey string, offset, length int64) ([]byte, bool) {
	c.mu.Lock()
	e := c.ents[ukey]
	if e != nil {
		c.lru.MoveToFront(e.el)
	}
	c.mu.Unlock()
	if e == nil || offset+length > e.size {
		return nil, false
	}
	fd, err := unix.Open(e.path, unix.O_RDONLY|unix.O_DIRECT|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, false
	}
	defer unix.Close(fd)
	start := offset &^ (readCacheAlign - 1)
	end := padded(offset + length)
	buf := alignedBlock(int(end - start))
	n, err := unix.Pread(fd, buf, start)
	if err != nil || int64(n) < offset+length-start {
		return nil, false
	}
	out := make([]byte, length)
	copy(out, buf[offset-start:])
	return out, true
}

// read returns [offset, offset+length) of the object, or false unless every
// unit the range touches is present.
func (c *readCache) read(key string, offset, length uint32) ([]byte, bool) {
	if !c.ready.Load() || c.closed.Load() || length == 0 {
		return nil, false
	}
	first, last := offset/readCacheUnit, (offset+length-1)/readCacheUnit
	out := make([]byte, 0, length)
	for u := first; u <= last; u++ {
		us := u * readCacheUnit
		lo, hi := max(offset, us)-us, min(offset+length, us+readCacheUnit)-us
		b, ok := c.readUnit(unitKey(key, u), int64(lo), int64(hi-lo))
		if !ok {
			c.misses.Add(1)
			telemetry.RecordReadCacheEvent(context.Background(), "miss", 1)
			return nil, false
		}
		out = append(out, b...)
	}
	c.hits.Add(1)
	telemetry.RecordReadCacheEvent(context.Background(), "hit", 1)
	return out, true
}

// drop removes every unit that [offset, offset+length) touches.
func (c *readCache) drop(key string, offset, length uint32) {
	if length == 0 {
		return
	}
	var paths []string
	c.mu.Lock()
	for u := offset / readCacheUnit; u <= (offset+length-1)/readCacheUnit; u++ {
		if e := c.ents[unitKey(key, u)]; e != nil {
			c.removeLocked(e)
			paths = append(paths, e.path)
		}
	}
	c.mu.Unlock()
	for _, p := range paths {
		_ = os.Remove(p)
	}
	c.aeadDrops.Add(int64(len(paths)))
	telemetry.RecordReadCacheEvent(context.Background(), "aead_drop", int64(len(paths)))
}

func (c *readCache) removeLocked(e *readCacheEnt) {
	c.lru.Remove(e.el)
	delete(c.ents, e.key)
	c.used -= padded(e.size)
}

// admitLocked admits a unit on its second miss within the ghost list.
func (c *readCache) admitLocked(ukey string) bool {
	if el := c.ghost[ukey]; el != nil {
		c.ghostL.Remove(el)
		delete(c.ghost, ukey)
		return true
	}
	c.ghost[ukey] = c.ghostL.PushFront(ukey)
	for c.ghostL.Len() > c.ghostCap {
		old := c.ghostL.Back()
		c.ghostL.Remove(old)
		k, _ := old.Value.(string)
		delete(c.ghost, k)
	}
	return false
}

// missed fills each unit of a missed range in the background. fetch reads
// [unitStart, unitStart+readCacheUnit) of the object.
func (c *readCache) missed(key string, offset, length uint32, fetch func(ctx context.Context, unitStart uint32) ([]byte, error)) {
	if !c.ready.Load() || c.closed.Load() || length == 0 {
		return
	}
	for u := offset / readCacheUnit; u <= (offset+length-1)/readCacheUnit; u++ {
		c.fillUnit(unitKey(key, u), u*readCacheUnit, fetch)
	}
}

func (c *readCache) fillUnit(ukey string, unitStart uint32, fetch func(ctx context.Context, unitStart uint32) ([]byte, error)) {
	c.mu.Lock()
	if _, busy := c.filling[ukey]; busy || c.ents[ukey] != nil || time.Now().Before(c.fillsOff) {
		c.mu.Unlock()
		return
	}
	if !c.admitLocked(ukey) {
		c.mu.Unlock()
		c.admitSkips.Add(1)
		return
	}
	select {
	case c.sem <- struct{}{}:
	default:
		c.mu.Unlock()
		c.fillDrops.Add(1)
		telemetry.RecordReadCacheEvent(context.Background(), "fill_drop", 1)
		return
	}
	c.filling[ukey] = struct{}{}
	c.reserved += readCacheUnit
	c.mu.Unlock()
	c.wg.Go(func() {
		defer func() {
			c.mu.Lock()
			delete(c.filling, ukey)
			c.reserved -= readCacheUnit
			c.mu.Unlock()
			<-c.sem
		}()
		if !c.headroom() {
			c.guardStops.Add(1)
			telemetry.RecordReadCacheEvent(context.Background(), "guard_stop", 1)
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, readCacheFillTime)
		defer cancel()
		data, err := fetch(ctx, unitStart)
		if err != nil || len(data) == 0 || c.closed.Load() {
			return
		}
		if err := c.put(ukey, data); err != nil {
			c.mu.Lock()
			c.fillsOff = time.Now().Add(readCacheFillPause)
			c.mu.Unlock()
			return
		}
		c.fills.Add(1)
		c.fillBytes.Add(int64(len(data)))
		telemetry.RecordReadCacheEvent(context.Background(), "fill", 1)
	})
}

// headroom reports whether one more unit keeps free space above the reserve
// and its margin. Below half the reserve it also evicts the oldest 10%.
func (c *readCache) headroom() bool {
	free, total, err := c.statfs(c.dir)
	if err != nil || total == 0 {
		return false
	}
	reserve := total * readCacheReservePct / 100
	c.mu.Lock()
	reserved := uint64(c.reserved) //nolint:gosec // never negative
	c.mu.Unlock()
	if free < reserve/2 {
		c.evictFraction(10)
	}
	return free >= reserved+reserve+readCacheMargin
}

func (c *readCache) evictFraction(pct int) {
	c.mu.Lock()
	n := c.lru.Len() * pct / 100
	victims := c.evictLocked(func() bool { n--; return n >= 0 })
	c.mu.Unlock()
	c.removeFiles(victims)
}

func (c *readCache) evictLocked(more func() bool) []string {
	var paths []string
	for c.lru.Len() > 0 && more() {
		e, _ := c.lru.Back().Value.(*readCacheEnt)
		c.removeLocked(e)
		paths = append(paths, e.path)
	}
	return paths
}

func (c *readCache) removeFiles(paths []string) {
	for _, p := range paths {
		_ = os.Remove(p)
	}
	c.evicts.Add(int64(len(paths)))
	telemetry.RecordReadCacheEvent(context.Background(), "evict", int64(len(paths)))
}

// put writes one unit to a temporary name and renames it, so a stop never
// leaves a partial unit under a final name.
func (c *readCache) put(ukey string, data []byte) error {
	size := int64(len(data))
	final := c.unitPath(ukey, size)
	if err := c.raiseMark(padded(size)); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return err
	}
	buf := alignedBlock(int(padded(size)))
	copy(buf, data)
	tmp := final + ".tmp"
	fd, err := unix.Open(tmp, unix.O_CREAT|unix.O_WRONLY|unix.O_TRUNC|unix.O_DIRECT|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	_, werr := unix.Pwrite(fd, buf, 0)
	cerr := unix.Close(fd)
	if werr != nil || cerr != nil {
		_ = os.Remove(tmp)
		return errors.Join(werr, cerr)
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	e := &readCacheEnt{key: ukey, path: final, size: size}
	c.mu.Lock()
	if c.ents[ukey] != nil || c.closed.Load() {
		c.mu.Unlock()
		return nil
	}
	e.el = c.lru.PushFront(e)
	c.ents[ukey] = e
	c.used += padded(size)
	victims := c.evictLocked(func() bool { return c.used > c.capBytes })
	c.mu.Unlock()
	c.removeFiles(victims)
	return nil
}

// raiseMark keeps the usage file at or above the bytes on disk: before use
// passes the mark it is raised by a step and synced.
func (c *readCache) raiseMark(add int64) error {
	c.mu.Lock()
	need := c.used + c.reserved + add
	if need <= c.mark {
		c.mu.Unlock()
		return nil
	}
	mark := need + readCacheMarkStep
	c.mark = mark
	c.mu.Unlock()
	return writeUsage(c.dir, mark)
}

func writeUsage(dir string, n int64) error {
	tmp := filepath.Join(dir, ReadCacheUsage+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(strconv.FormatInt(n, 10))
	serr := f.Sync()
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(dir, ReadCacheUsage))
}

// ReadCacheUsageBytes reads a cache directory's usage mark; 0 when absent.
func ReadCacheUsageBytes(dir string) int64 {
	b, err := os.ReadFile(filepath.Join(dir, ReadCacheUsage))
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return max(n, 0)
}

// rebuild indexes the units a previous process left, oldest first by fill
// time. It works inside an os.Root, so a symbolic link cannot lead it out.
func (c *readCache) rebuild() {
	if c.rebuildFn != nil {
		c.rebuildFn()
	}
	root, err := os.OpenRoot(c.dir)
	if err != nil {
		return
	}
	defer root.Close()
	type found struct {
		ent *readCacheEnt
		mod time.Time
	}
	var all []found
	for i := range 256 {
		if c.ctx.Err() != nil {
			return
		}
		sub := fmt.Sprintf("%02x", i)
		for _, f := range c.scanSub(root, sub) {
			all = append(all, found{f.ent, f.mod})
		}
	}
	slices.SortFunc(all, func(a, b found) int { return a.mod.Compare(b.mod) })
	c.mu.Lock()
	for _, f := range all {
		if c.ents[f.ent.key] != nil {
			continue
		}
		f.ent.el = c.lru.PushFront(f.ent)
		c.ents[f.ent.key] = f.ent
		c.used += padded(f.ent.size)
	}
	victims := c.evictLocked(func() bool { return c.used > c.capBytes })
	c.mu.Unlock()
	c.removeFiles(victims)
}

type scannedUnit struct {
	ent *readCacheEnt
	mod time.Time
}

// scanSub lists one hash subdirectory, removes partial units and returns the rest.
func (c *readCache) scanSub(root *os.Root, sub string) []scannedUnit {
	d, err := root.Open(sub)
	if err != nil {
		return nil
	}
	des, _ := d.ReadDir(-1)
	_ = d.Close()
	var out []scannedUnit
	for _, de := range des {
		name := de.Name()
		if !de.Type().IsRegular() {
			continue
		}
		if strings.HasSuffix(name, ".tmp") {
			_ = root.Remove(filepath.Join(sub, name))
			continue
		}
		ent, ok := parseUnitName(name)
		if !ok {
			continue
		}
		info, err := de.Info()
		if err != nil {
			continue
		}
		ent.path = filepath.Join(c.dir, sub, name)
		out = append(out, scannedUnit{ent, info.ModTime()})
	}
	return out
}

// parseUnitName reads the key and size from a unit file name.
func parseUnitName(name string) (*readCacheEnt, bool) {
	dash := strings.LastIndexByte(name, '-')
	if dash < 0 {
		return nil, false
	}
	raw, err := hex.DecodeString(name[:dash])
	if err != nil {
		return nil, false
	}
	size, err := strconv.ParseInt(name[dash+1:], 10, 64)
	if err != nil || size <= 0 || size > readCacheUnit {
		return nil, false
	}
	return &readCacheEnt{key: string(raw), size: size}, true
}

// close stops fills, waits for them and writes the exact usage.
func (c *readCache) close() string {
	if !c.closed.CompareAndSwap(false, true) {
		return ""
	}
	c.cancel()
	c.wg.Wait()
	c.mu.Lock()
	used, n := c.used, len(c.ents)
	c.mu.Unlock()
	_ = writeUsage(c.dir, used)
	return fmt.Sprintf("read cache: hits=%d misses=%d fills=%d fillMiB=%d fillDrops=%d admitSkips=%d evicts=%d guardStops=%d aeadDrops=%d units=%d usedMiB=%d",
		c.hits.Load(), c.misses.Load(), c.fills.Load(), c.fillBytes.Load()>>20, c.fillDrops.Load(), c.admitSkips.Load(),
		c.evicts.Load(), c.guardStops.Load(), c.aeadDrops.Load(), n, used>>20)
}
