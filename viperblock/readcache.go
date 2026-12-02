package viperblock

import (
	"container/list"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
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
	readCacheCloseWait  = 2 * time.Second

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
	path string // relative to the cache root
	size int64
	el   *list.Element
}

type unlinkDebt struct {
	path string
	size int64
}

// readCache keeps units of chunk objects (ciphertext) on local disk. Any local
// error is a miss: the caller then reads the backend. All file access goes
// through an os.Root, so nothing it does can leave the cache directory.
type readCache struct {
	dir      string
	root     *os.Root
	capBytes int64
	statfs   func(path string) (free, total uint64, err error)

	mu       sync.Mutex
	ents     map[string]*readCacheEnt
	lru      *list.List
	used     int64 // bytes of indexed units, unlinks that failed and fills being written
	filling  map[string]struct{}
	ghost    map[string]*list.Element
	ghostL   *list.List
	ghostCap int
	reserved int64
	fillsOff time.Time
	debts    []unlinkDebt

	markMu sync.Mutex // orders usage mark writes; held while one is made durable
	mark   int64      // the last durable usage mark

	ready     atomic.Bool
	closed    atomic.Bool
	sem       chan struct{}
	wg        sync.WaitGroup
	ctx       context.Context
	cancel    context.CancelFunc
	rebuildFn func()            // test hook: runs before the rebuild lists the directory
	removeFn  func(path string) // test hook: sees each unit file removal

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

// newReadCache opens a cache directory. It makes the directory when it does
// not exist, and refuses a symbolic link or an existing directory that is not
// empty and has no marker: that directory belongs to something else.
func newReadCache(dir string, capBytes int64) (*readCache, error) {
	if dir == "" || capBytes < readCacheUnit {
		return nil, fmt.Errorf("read cache: bad directory %q or cap %d", dir, capBytes)
	}
	if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	if err := os.Mkdir(dir, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	if !fi.IsDir() || fi.Mode()&fs.ModeSymlink != 0 {
		return nil, fmt.Errorf("read cache: %s is not a plain directory", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, fmt.Errorf("read cache: %w", err)
	}
	if err := claimCacheDir(root, dir); err != nil {
		_ = root.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &readCache{
		dir: dir, root: root, capBytes: capBytes, statfs: statfsFree,
		ents: map[string]*readCacheEnt{}, lru: list.New(), filling: map[string]struct{}{},
		ghost: map[string]*list.Element{}, ghostL: list.New(), ghostCap: int(4 * capBytes / readCacheUnit),
		sem: make(chan struct{}, readCacheFills), ctx: ctx, cancel: cancel,
	}
	c.mark = readUsageMark(root)
	return c, nil
}

// claimCacheDir accepts a directory with a plain marker file, or an empty one,
// which it marks.
func claimCacheDir(root *os.Root, dir string) error {
	if m, err := root.Lstat(ReadCacheMarker); err == nil {
		if !m.Mode().IsRegular() {
			return fmt.Errorf("read cache: %s marker is not a plain file", dir)
		}
		return nil
	}
	f, err := root.Open(".")
	if err != nil {
		return fmt.Errorf("read cache: %w", err)
	}
	names, err := f.Readdirnames(1)
	_ = f.Close()
	if err == nil && len(names) > 0 {
		return fmt.Errorf("read cache: %s is not empty and has no marker", dir)
	}
	m, err := root.OpenFile(ReadCacheMarker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("read cache: %w", err)
	}
	return m.Close()
}

func readUsageMark(root *os.Root) int64 {
	b, err := root.ReadFile(ReadCacheUsage)
	if err != nil {
		return 0
	}
	n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return max(n, 0)
}

func (c *readCache) start() {
	c.wg.Go(func() {
		if c.rebuild() {
			c.ready.Store(true)
		}
	})
}

func unitKey(key string, unit uint32) string { return key + "#" + strconv.FormatUint(uint64(unit), 10) }

func unitPath(ukey string, size int64) string {
	h := fnv.New32a()
	_, _ = h.Write([]byte(ukey))
	return filepath.Join(fmt.Sprintf("%02x", h.Sum32()&0xff), fmt.Sprintf("%s-%d", hex.EncodeToString([]byte(ukey)), size))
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
	f, err := c.root.OpenFile(e.path, os.O_RDONLY|syscall.O_DIRECT, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	start := offset &^ (readCacheAlign - 1)
	end := padded(offset + length)
	buf := alignedBlock(int(end - start))
	n, _ := f.ReadAt(buf, start)
	if int64(n) < offset+length-start {
		// A unit shorter than its name says is dropped, so a later miss refills it.
		c.mu.Lock()
		if c.ents[ukey] == e {
			c.unindexLocked(e)
		} else {
			e = nil
		}
		c.mu.Unlock()
		if e != nil {
			c.unlink([]*readCacheEnt{e})
		}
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
	var victims []*readCacheEnt
	c.mu.Lock()
	for u := offset / readCacheUnit; u <= (offset+length-1)/readCacheUnit; u++ {
		if e := c.ents[unitKey(key, u)]; e != nil {
			c.unindexLocked(e)
			victims = append(victims, e)
		}
	}
	c.mu.Unlock()
	c.unlink(victims)
	c.aeadDrops.Add(int64(len(victims)))
	telemetry.RecordReadCacheEvent(context.Background(), "aead_drop", int64(len(victims)))
}

// unindexLocked removes an entry from the index; its bytes stay charged until
// its file is gone.
func (c *readCache) unindexLocked(e *readCacheEnt) {
	c.lru.Remove(e.el)
	delete(c.ents, e.key)
}

// unlink removes files of unindexed entries and releases their bytes. A file
// that cannot be removed stays charged and is tried again later.
func (c *readCache) unlink(victims []*readCacheEnt) {
	var freed int64
	var failed []unlinkDebt
	for _, e := range victims {
		if err := c.removeUnit(e.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			failed = append(failed, unlinkDebt{e.path, padded(e.size)})
			continue
		}
		freed += padded(e.size)
	}
	c.mu.Lock()
	c.used -= freed
	c.debts = append(c.debts, failed...)
	c.mu.Unlock()
}

func (c *readCache) removeUnit(path string) error {
	if c.removeFn != nil {
		c.removeFn(path)
	}
	return c.root.Remove(path)
}

func (c *readCache) retryDebts() {
	c.mu.Lock()
	debts := c.debts
	c.debts = nil
	c.mu.Unlock()
	var freed int64
	var still []unlinkDebt
	for _, d := range debts {
		if err := c.removeUnit(d.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			still = append(still, d)
			continue
		}
		freed += d.size
	}
	c.mu.Lock()
	c.used -= freed
	c.debts = append(c.debts, still...)
	c.mu.Unlock()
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

// missed fills each unit of a range that was read and verified, in the
// background. fetch reads the unit at unitStart from the backend; check
// accepts the fetched unit only if it agrees with what was verified.
func (c *readCache) missed(key string, offset, length uint32, fetch func(ctx context.Context, unitStart uint32) ([]byte, error), check func(unitStart uint32, unit []byte) bool) {
	if !c.ready.Load() || c.closed.Load() || length == 0 {
		return
	}
	for u := offset / readCacheUnit; u <= (offset+length-1)/readCacheUnit; u++ {
		c.fillUnit(unitKey(key, u), u*readCacheUnit, fetch, check)
	}
}

func (c *readCache) fillUnit(ukey string, unitStart uint32, fetch func(ctx context.Context, unitStart uint32) ([]byte, error), check func(uint32, []byte) bool) {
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
			return
		}
		ctx, cancel := context.WithTimeout(c.ctx, readCacheFillTime)
		defer cancel()
		data, err := fetch(ctx, unitStart)
		if err != nil || len(data) == 0 || c.closed.Load() || (check != nil && !check(unitStart, data)) {
			return
		}
		if err := c.put(ukey, data); err != nil {
			if !errors.Is(err, errNoHeadroom) {
				c.mu.Lock()
				c.fillsOff = time.Now().Add(readCacheFillPause)
				c.mu.Unlock()
			}
			return
		}
		c.fills.Add(1)
		c.fillBytes.Add(int64(len(data)))
		telemetry.RecordReadCacheEvent(context.Background(), "fill", 1)
	})
}

var errNoHeadroom = errors.New("read cache: no headroom")

// headroom reports whether one more unit keeps free space above the reserve
// and its margin. Below half the reserve it also evicts the oldest 10%.
func (c *readCache) headroom() bool {
	free, total, err := c.statfs(c.dir)
	if err != nil || total == 0 {
		c.guardStops.Add(1)
		return false
	}
	reserve := total * readCacheReservePct / 100
	c.mu.Lock()
	reserved := uint64(c.reserved) //nolint:gosec // never negative
	c.mu.Unlock()
	if free < reserve/2 {
		c.evictFraction(10)
	}
	if free < reserved+reserve+readCacheMargin {
		c.guardStops.Add(1)
		telemetry.RecordReadCacheEvent(context.Background(), "guard_stop", 1)
		return false
	}
	return true
}

func (c *readCache) evictFraction(pct int) {
	c.mu.Lock()
	n := c.lru.Len() * pct / 100
	victims := c.evictLocked(func() bool { n--; return n >= 0 }, nil)
	c.mu.Unlock()
	c.unlink(victims)
	c.countEvicts(len(victims))
}

// evictLocked unindexes the oldest entries while more is true, adding their
// bytes to freeing; the bytes stay charged until unlink removes the files.
func (c *readCache) evictLocked(more func() bool, freeing *int64) []*readCacheEnt {
	var victims []*readCacheEnt
	for c.lru.Len() > 0 && more() {
		e, _ := c.lru.Back().Value.(*readCacheEnt)
		c.unindexLocked(e)
		victims = append(victims, e)
		if freeing != nil {
			*freeing += padded(e.size)
		}
	}
	return victims
}

func (c *readCache) countEvicts(n int) {
	c.evicts.Add(int64(n))
	telemetry.RecordReadCacheEvent(context.Background(), "evict", int64(n))
}

// put makes room under the cap, raises the durable usage mark, checks the
// free space again and only then writes the unit, under a temporary name that
// is renamed into place so a stop never leaves a partial unit.
func (c *readCache) put(ukey string, data []byte) error {
	size := int64(len(data))
	need := padded(size)
	c.retryDebts()
	c.mu.Lock()
	var freeing int64
	victims := c.evictLocked(func() bool { return c.used-freeing+need > c.capBytes }, &freeing)
	c.mu.Unlock()
	c.unlink(victims)
	c.countEvicts(len(victims))
	// Admit the write only if everything still charged (units, writes in
	// progress and files whose unlink failed) leaves room for it.
	c.mu.Lock()
	if c.used+need > c.capBytes {
		c.mu.Unlock()
		return errNoHeadroom
	}
	c.used += need // charged from here until the file is gone
	c.mu.Unlock()

	release := func() {
		c.mu.Lock()
		c.used -= need
		c.mu.Unlock()
	}
	if err := c.raiseMark(); err != nil {
		release()
		return err
	}
	if !c.headroom() {
		release()
		return errNoHeadroom
	}
	final := unitPath(ukey, size)
	if err := c.root.Mkdir(filepath.Dir(final), 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		release()
		return err
	}
	tmp := final + ".tmp"
	// A temporary file that cannot be removed stays charged as a debt.
	dropTmp := func() {
		if err := c.removeUnit(tmp); err != nil && !errors.Is(err, fs.ErrNotExist) {
			c.mu.Lock()
			c.debts = append(c.debts, unlinkDebt{tmp, need})
			c.mu.Unlock()
			return
		}
		release()
	}
	if err := c.writeUnit(tmp, data, need); err != nil {
		dropTmp()
		return err
	}
	if err := c.root.Rename(tmp, final); err != nil {
		dropTmp()
		return err
	}
	c.mu.Lock()
	if c.ents[ukey] != nil {
		// The same unit, renamed over its own file: keep it, drop our charge.
		c.used -= need
		c.mu.Unlock()
		return nil
	}
	e := &readCacheEnt{key: ukey, path: final, size: size}
	e.el = c.lru.PushFront(e)
	c.ents[ukey] = e
	c.mu.Unlock()
	return nil
}

func (c *readCache) writeUnit(name string, data []byte, n int64) error {
	f, err := c.root.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_DIRECT, 0o600)
	if err != nil {
		return err
	}
	buf := alignedBlock(int(n))
	copy(buf, data)
	_, werr := f.Write(buf)
	return errors.Join(werr, f.Close())
}

// raiseMark keeps the durable usage mark at or above the bytes charged. A new
// mark is made durable before any allocation can count on it.
func (c *readCache) raiseMark() error {
	c.markMu.Lock()
	defer c.markMu.Unlock()
	c.mu.Lock()
	need := c.used + c.reserved
	c.mu.Unlock()
	if need <= c.mark {
		return nil
	}
	mark := need + readCacheMarkStep
	if err := c.writeUsage(mark); err != nil {
		return err
	}
	c.mark = mark
	return nil
}

// writeUsage writes n to the usage file through a temporary name, then syncs
// the file and the directory. Caller holds markMu.
func (c *readCache) writeUsage(n int64) error {
	tmp := ReadCacheUsage + ".tmp"
	f, err := c.root.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, werr := f.WriteString(strconv.FormatInt(n, 10))
	serr := f.Sync()
	if err := errors.Join(werr, serr, f.Close()); err != nil {
		return err
	}
	if err := c.root.Rename(tmp, ReadCacheUsage); err != nil {
		return err
	}
	d, err := c.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

// ReadCacheUsageBytes reads a cache directory's usage mark; 0 when absent.
func ReadCacheUsageBytes(dir string) int64 {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 0
	}
	defer root.Close()
	return readUsageMark(root)
}

type scannedUnit struct {
	ent *readCacheEnt
	mod time.Time
}

// rebuild indexes the units a previous process left, oldest first by fill
// time. It stops early when the cache closes, and then reports false.
func (c *readCache) rebuild() bool {
	if c.rebuildFn != nil {
		c.rebuildFn()
	}
	var all []scannedUnit
	for i := range 256 {
		if c.ctx.Err() != nil {
			return false
		}
		units, ok := c.scanSub(fmt.Sprintf("%02x", i))
		if !ok {
			// An index that missed files would undercount them: the cache
			// stays off and the conservative usage mark stays.
			return false
		}
		all = append(all, units...)
	}
	if c.ctx.Err() != nil {
		return false
	}
	slices.SortFunc(all, func(a, b scannedUnit) int { return a.mod.Compare(b.mod) })
	c.mu.Lock()
	for _, f := range all {
		if c.ents[f.ent.key] != nil {
			continue
		}
		f.ent.el = c.lru.PushFront(f.ent)
		c.ents[f.ent.key] = f.ent
		c.used += padded(f.ent.size)
	}
	var freeing int64
	victims := c.evictLocked(func() bool { return c.used-freeing > c.capBytes }, &freeing)
	c.mu.Unlock()
	c.unlink(victims)
	c.countEvicts(len(victims))
	return true
}

// scanSub lists one hash subdirectory. It removes only partial units whose
// names it can parse, and returns the complete units.
func (c *readCache) scanSub(sub string) ([]scannedUnit, bool) {
	d, err := c.root.Open(sub)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, true
	}
	if err != nil {
		return nil, false
	}
	des, err := d.ReadDir(-1)
	_ = d.Close()
	if err != nil {
		return nil, false
	}
	var out []scannedUnit
	for _, de := range des {
		name := de.Name()
		if !de.Type().IsRegular() {
			continue
		}
		base, partial := strings.CutSuffix(name, ".tmp")
		ent, ok := parseUnitName(base)
		if !ok {
			continue
		}
		if partial {
			// A partial unit that cannot be removed stays charged as a debt.
			path := filepath.Join(sub, name)
			if err := c.removeUnit(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				c.mu.Lock()
				c.used += padded(ent.size)
				c.debts = append(c.debts, unlinkDebt{path, padded(ent.size)})
				c.mu.Unlock()
			}
			continue
		}
		info, err := de.Info()
		if err != nil {
			return nil, false
		}
		ent.path = filepath.Join(sub, name)
		out = append(out, scannedUnit{ent, info.ModTime()})
	}
	return out, true
}

// parseUnitName reads the key and size from a unit file name.
func parseUnitName(name string) (*readCacheEnt, bool) {
	keyHex, sizeText, ok := strings.Cut(name, "-")
	if !ok {
		return nil, false
	}
	raw, err := hex.DecodeString(keyHex)
	if err != nil || !strings.Contains(string(raw), "#") {
		return nil, false
	}
	size, err := strconv.ParseInt(sizeText, 10, 64)
	if err != nil || size <= 0 || size > readCacheUnit {
		return nil, false
	}
	return &readCacheEnt{key: string(raw), size: size}, true
}

// close stops fills and the rebuild. It waits at most readCacheCloseWait; if
// work is still running, the conservative usage mark stays as it is.
func (c *readCache) close() string {
	if !c.closed.CompareAndSwap(false, true) {
		return ""
	}
	c.cancel()
	deadline := time.NewTimer(readCacheCloseWait)
	defer deadline.Stop()
	done := make(chan struct{})
	go func() { c.wg.Wait(); close(done) }()
	finished := true
	select {
	case <-done:
	case <-deadline.C:
		finished = false
	}
	// Failed unlinks stay charged for the next process; close does not retry
	// them. After a timeout, close does not wait for the index lock either.
	var used int64
	n := -1
	if finished {
		c.mu.Lock()
		used, n = c.used, len(c.ents)
		c.mu.Unlock()
	}
	// The exact mark is written only when the rebuild indexed every file and
	// the write ends within the same budget; otherwise the conservative mark stays.
	if finished && c.ready.Load() {
		wrote := make(chan struct{})
		go func() {
			c.markMu.Lock()
			if c.writeUsage(used) == nil {
				c.mark = used
			}
			c.markMu.Unlock()
			close(wrote)
		}()
		select {
		case <-wrote:
			_ = c.root.Close()
		case <-deadline.C:
			finished = false
		}
	}
	return fmt.Sprintf("read cache: hits=%d misses=%d fills=%d fillMiB=%d fillDrops=%d admitSkips=%d evicts=%d guardStops=%d aeadDrops=%d units=%d usedMiB=%d finished=%t",
		c.hits.Load(), c.misses.Load(), c.fills.Load(), c.fillBytes.Load()>>20, c.fillDrops.Load(), c.admitSkips.Load(),
		c.evicts.Load(), c.guardStops.Load(), c.aeadDrops.Load(), n, used>>20, finished)
}
