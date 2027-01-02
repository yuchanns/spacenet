package runtime

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/yuchanns/moelua"
)

// LayeredFS resolves Lua source files across priority-ordered layers:
//  1. Local OS disk (unless disabled)
//  2. User-provided fs.FS layers (WithFS)
//  3. Opt-in plugin embedded fs.FS layers
//  4. Core embedded Skynet Lua fs.FS
type LayeredFS struct {
	baseDir     string
	disableOSFS bool
	layers      []fs.FS
}

func NewLayeredFS(baseDir string, disableOSFS bool, layers ...fs.FS) *LayeredFS {
	out := make([]fs.FS, 0, len(layers))
	for _, l := range layers {
		if l != nil {
			out = append(out, l)
		}
	}
	return &LayeredFS{
		baseDir:     baseDir,
		disableOSFS: disableOSFS,
		layers:      out,
	}
}

func normalizeVFSPath(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	cleaned := path.Clean(p)
	cleaned = strings.TrimPrefix(cleaned, "./")
	cleaned = strings.TrimPrefix(cleaned, "/")
	return cleaned
}

func (l *LayeredFS) resolveOSPath(name string) string {
	if filepath.IsAbs(name) || l.baseDir == "" {
		return name
	}
	return filepath.Join(l.baseDir, filepath.FromSlash(name))
}

// Exists reports whether name refers to a readable file in any layer.
func (l *LayeredFS) Exists(name string) bool {
	if name == "" {
		return false
	}
	if !l.disableOSFS {
		osPath := l.resolveOSPath(name)
		if fi, err := os.Stat(osPath); err == nil && !fi.IsDir() {
			return true
		}
	}
	vpath := normalizeVFSPath(name)
	if vpath == "." || vpath == "" || strings.HasPrefix(vpath, "..") {
		return false
	}
	for _, layer := range l.layers {
		if fi, err := fs.Stat(layer, vpath); err == nil && !fi.IsDir() {
			return true
		}
	}
	return false
}

// ReadFile reads name from the highest-priority layer that contains it.
func (l *LayeredFS) ReadFile(name string) ([]byte, string, error) {
	if !l.disableOSFS {
		osPath := l.resolveOSPath(name)
		fi, err := os.Stat(osPath)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				return nil, "", fmt.Errorf("cannot open %s: %w", name, err)
			}
		} else if !fi.IsDir() {
			data, rerr := os.ReadFile(osPath)
			if rerr == nil {
				return data, name, nil
			}
			if !errors.Is(rerr, fs.ErrNotExist) {
				return nil, "", fmt.Errorf("cannot open %s: %w", name, rerr)
			}
		}
	}
	vpath := normalizeVFSPath(name)
	if vpath != "." && vpath != "" && !strings.HasPrefix(vpath, "..") {
		for _, layer := range l.layers {
			fi, err := fs.Stat(layer, vpath)
			if err != nil {
				if !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, fs.ErrInvalid) {
					return nil, "", fmt.Errorf("cannot open %s: %w", name, err)
				}
				continue
			}
			if fi.IsDir() {
				continue
			}
			data, rerr := fs.ReadFile(layer, vpath)
			if rerr == nil {
				return data, name, nil
			}
			if !errors.Is(rerr, fs.ErrNotExist) {
				return nil, "", fmt.Errorf("cannot open %s: %w", name, rerr)
			}
		}
	}
	return nil, "", fmt.Errorf("cannot open %s: No such file or directory", name)
}

// LoadChunkUncached reads filename fresh from LayeredFS and compiles it without
// consulting or updating CodeCache (default "bt" mode).
func (l *LayeredFS) LoadChunkUncached(filename string) (*moelua.Chunk, error) {
	return l.LoadChunkUncachedMode(filename, "bt")
}

func trimCString(s string) string {
	if nul := strings.IndexByte(s, 0); nul >= 0 {
		return s[:nul]
	}
	return s
}

// LoadChunkUncachedMode reads filename fresh from LayeredFS and compiles it with
// the given Lua loadfile mode ("bt", "t", "b") without consulting CodeCache.
func (l *LayeredFS) LoadChunkUncachedMode(filename, mode string) (*moelua.Chunk, error) {
	filename = trimCString(filename)
	hasMode := mode != ""
	if hasMode {
		mode = trimCString(mode)
	}
	return l.loadChunkUncachedMode(filename, mode, hasMode)
}

func (l *LayeredFS) loadChunkUncachedMode(filename, mode string, hasMode bool) (*moelua.Chunk, error) {
	data, resolvedName, err := l.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	return compileChunkBytes("@"+resolvedName, data, mode, hasMode)
}

// loadBytesIntoState reads filename from LayeredFS, strips BOM and optional
// leading '#' shebang (matching Lua 5.5 lauxlib.c:skipcomment), and loads it
// directly into s with the provided load options (mode and/or env).
// Callers must pass C-string-trimmed filename and mode.
func (l *LayeredFS) loadBytesIntoState(s *moelua.State, filename, mode string, hasMode bool, envVal moelua.Value, hasEnv bool) (moelua.Value, error) {
	data, resolvedName, err := l.ReadFile(filename)
	if err != nil {
		return moelua.Nil(), err
	}
	body, _ := stripChunkHeader(data)
	var opts [2]moelua.LoadOption
	n := 0
	if hasMode {
		opts[n] = moelua.WithLoadMode(mode)
		n++
	}
	if hasEnv {
		opts[n] = moelua.WithLoadEnv(envVal)
		n++
	}
	return s.LoadBytes("@"+resolvedName, body, opts[:n]...)
}

// SearchPath implements Lua 5.5 package.searchpath(name, path [, sep [, rep]])
// across OS disk and embedded VFS layers, matching 3rd/lua/loadlib.c:464-525:
// truncate all 4 arguments at the first NUL byte, replace sep -> rep in name,
// substitute '?' -> name across the full path template BEFORE splitting on ';',
// test every segment (including empty segments), and format the failure list
// without a leading "\n\t".
func (l *LayeredFS) SearchPath(name, pathTemplate, sep, rep string) (string, string) {
	name = trimCString(name)
	pathTemplate = trimCString(pathTemplate)
	sep = trimCString(sep)
	rep = trimCString(rep)
	if sep != "" && strings.Contains(name, sep) {
		name = strings.ReplaceAll(name, sep, rep)
	}
	expanded := strings.ReplaceAll(pathTemplate, "?", name)
	for _, candidate := range strings.Split(expanded, ";") {
		if l.Exists(candidate) {
			return candidate, ""
		}
	}
	return "", "no file '" + strings.ReplaceAll(expanded, ";", "'\n\tno file '") + "'"
}

// CodeCacheMode controls per-service bytecode sharing (matching 3rd/lua/lauxlib.c:1298-1339).
type CodeCacheMode int

const (
	CodeCacheOFF   CodeCacheMode = 0
	CodeCacheEXIST CodeCacheMode = 1
	CodeCacheON    CodeCacheMode = 2
)

func (m CodeCacheMode) String() string {
	switch m {
	case CodeCacheOFF:
		return "OFF"
	case CodeCacheEXIST:
		return "EXIST"
	case CodeCacheON:
		return "ON"
	default:
		return "ON"
	}
}

func ParseCodeCacheMode(name string) (CodeCacheMode, error) {
	switch name {
	case "OFF":
		return CodeCacheOFF, nil
	case "EXIST":
		return CodeCacheEXIST, nil
	case "ON":
		return CodeCacheON, nil
	default:
		return CodeCacheON, fmt.Errorf("invalid option '%s' (expected 'OFF', 'EXIST', or 'ON')", name)
	}
}

// CodeCache caches ONLY successfully compiled immutable *moelua.Chunk prototypes
// shared across all actors in a Node, matching Skynet 3rd/lua/lauxlib.c:1341-1375.
// Cache mode (OFF/EXIST/ON) is owned per Lua service in its own State Registry,
// and missing files / searchpath misses are NEVER negatively cached.
type CodeCache struct {
	vfs *LayeredFS

	mu     sync.RWMutex
	chunks map[string]*moelua.Chunk
}

func NewCodeCache(vfs *LayeredFS) *CodeCache {
	return &CodeCache{
		vfs:    vfs,
		chunks: make(map[string]*moelua.Chunk),
	}
}

func (c *CodeCache) Clear() {
	c.mu.Lock()
	c.chunks = make(map[string]*moelua.Chunk)
	c.mu.Unlock()
}

// loadIntoState implements Skynet's luaL_loadfilex (3rd/lua/lauxlib.c:1255-1384):
//   - Cache keys use the raw C-string filename verbatim (matching load_proto /
//     save_proto; embedded fs.FS path normalization stays confined to LayeredFS).
//   - CodeCacheOFF or CodeCacheEXIST miss loads directly into s with mode/env options.
//   - Cache hit clones the cached immutable *moelua.Chunk into s with env only
//     (matching lauxlib.c:1351-1355: no mode re-check on cache hit).
//   - CodeCacheON miss compiles honoring mode, caches on success, and instantiates into s.
//
// Callers must pass C-string-trimmed filename and mode.
func (c *CodeCache) loadIntoState(s *moelua.State, filename, mode string, hasMode bool, envVal moelua.Value, hasEnv bool, cacheMode CodeCacheMode) (moelua.Value, error) {
	if cacheMode == CodeCacheOFF {
		return c.vfs.loadBytesIntoState(s, filename, mode, hasMode, envVal, hasEnv)
	}

	c.mu.RLock()
	ch, ok := c.chunks[filename]
	c.mu.RUnlock()
	if ok {
		if hasEnv {
			return s.Load(ch, moelua.WithLoadEnv(envVal))
		}
		return s.Load(ch)
	}

	if cacheMode == CodeCacheEXIST {
		return c.vfs.loadBytesIntoState(s, filename, mode, hasMode, envVal, hasEnv)
	}

	data, resolvedName, err := c.vfs.ReadFile(filename)
	if err != nil {
		return moelua.Nil(), err
	}
	ch, err = compileChunkBytes("@"+resolvedName, data, mode, hasMode)
	if err != nil {
		return moelua.Nil(), err
	}

	c.mu.Lock()
	if existing, exists := c.chunks[filename]; exists {
		ch = existing
	} else {
		c.chunks[filename] = ch
	}
	c.mu.Unlock()

	if hasEnv {
		return s.Load(ch, moelua.WithLoadEnv(envVal))
	}
	return s.Load(ch)
}

// LoadChunk returns a compiled immutable *moelua.Chunk for filename according to
// the caller service's CodeCacheMode and Lua loadfile mode ("bt", "t", "b").
func (c *CodeCache) LoadChunk(filename, loadMode string, cacheMode CodeCacheMode) (*moelua.Chunk, error) {
	filename = trimCString(filename)
	hasMode := loadMode != ""
	if hasMode {
		loadMode = trimCString(loadMode)
	}
	if cacheMode == CodeCacheOFF {
		return c.vfs.loadChunkUncachedMode(filename, loadMode, hasMode)
	}

	c.mu.RLock()
	ch, ok := c.chunks[filename]
	c.mu.RUnlock()
	if ok {
		return ch, nil
	}

	if cacheMode == CodeCacheEXIST {
		return c.vfs.loadChunkUncachedMode(filename, loadMode, hasMode)
	}

	data, resolvedName, err := c.vfs.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	ch, err = compileChunkBytes("@"+resolvedName, data, loadMode, hasMode)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if existing, exists := c.chunks[filename]; exists {
		ch = existing
	} else {
		c.chunks[filename] = ch
	}
	c.mu.Unlock()
	return ch, nil
}

// stripChunkHeader strips an optional UTF-8 BOM and an optional leading '#'
// shebang comment line BEFORE binary signature detection (matching Lua 5.5
// lauxlib.c:838-851 skipcomment -> LUA_SIGNATURE). For text files that had a
// shebang line, a leading '\n' is preserved to keep source line numbers aligned.
func stripChunkHeader(data []byte) ([]byte, bool) {
	if bytes.HasPrefix(data, []byte{0xEF, 0xBB, 0xBF}) {
		data = data[3:]
	}
	hadComment := false
	if len(data) > 0 && data[0] == '#' {
		hadComment = true
		if idx := bytes.IndexByte(data, '\n'); idx >= 0 {
			data = data[idx+1:]
		} else {
			data = nil
		}
	}
	if len(data) >= 4 && data[0] == 0x1b && data[1] == 'L' && data[2] == 'u' && data[3] == 'a' {
		return data, true
	}
	if hadComment {
		out := make([]byte, 1+len(data))
		out[0] = '\n'
		copy(out[1:], data)
		return out, false
	}
	return data, false
}

// compileChunkBytes strips UTF-8 BOM and leading '#' shebang BEFORE binary
// signature detection (matching Lua 5.5 lauxlib.c:838-851 skipcomment -> LUA_SIGNATURE),
// enforces mode ('b'/'t', including explicit empty mode "" rejecting both), and
// compiles preserving full debug metadata.
func compileChunkBytes(chunkName string, data []byte, mode string, hasMode bool) (*moelua.Chunk, error) {
	if !hasMode {
		mode = "bt"
	}
	body, isBin := stripChunkHeader(data)
	if isBin {
		if !strings.ContainsRune(mode, 'b') {
			return nil, fmt.Errorf("attempt to load a binary chunk (mode is '%s')", mode)
		}
		return moelua.LoadChunk(body)
	}
	if !strings.ContainsRune(mode, 't') {
		return nil, fmt.Errorf("attempt to load a text chunk (mode is '%s')", mode)
	}
	ch, err := moelua.Compile(chunkName, string(body))
	if err != nil {
		return nil, err
	}
	if ch == nil {
		return nil, errors.New("empty chunk")
	}
	return ch, nil
}
