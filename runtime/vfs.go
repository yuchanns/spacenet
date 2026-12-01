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
		if fi, err := os.Stat(osPath); err == nil && !fi.IsDir() {
			data, err := os.ReadFile(osPath)
			if err == nil {
				return data, name, nil
			}
		}
	}
	vpath := normalizeVFSPath(name)
	if vpath != "." && vpath != "" && !strings.HasPrefix(vpath, "..") {
		for _, layer := range l.layers {
			if fi, err := fs.Stat(layer, vpath); err == nil && !fi.IsDir() {
				data, err := fs.ReadFile(layer, vpath)
				if err == nil {
					return data, name, nil
				}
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

// LoadChunkUncachedMode reads filename fresh from LayeredFS and compiles it with
// the given Lua loadfile mode ("bt", "t", "b") without consulting CodeCache.
func (l *LayeredFS) LoadChunkUncachedMode(filename, mode string) (*moelua.Chunk, error) {
	data, resolvedName, err := l.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	ch, _, err := compileChunkBytes("@"+resolvedName, data, mode)
	return ch, err
}

// SearchPath implements Lua 5.5 package.searchpath(name, path [, sep [, rep]])
// across OS disk and embedded VFS layers so loader.lua and coroutine-mode
// skynet.require resolve embedded and disk modules uniformly.
func (l *LayeredFS) SearchPath(name, pathTemplate, sep, rep string) (string, string) {
	if sep != "" {
		name = strings.ReplaceAll(name, sep, rep)
	}
	var tried strings.Builder
	for _, tmpl := range strings.Split(pathTemplate, ";") {
		if tmpl == "" {
			continue
		}
		candidate := strings.ReplaceAll(tmpl, "?", name)
		if l.Exists(candidate) {
			return candidate, ""
		}
		tried.WriteString("\n\tno file '")
		tried.WriteString(candidate)
		tried.WriteString("'")
	}
	return "", tried.String()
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

type cachedChunk struct {
	chunk    *moelua.Chunk
	isBinary bool
}

// CodeCache caches ONLY successfully compiled immutable *moelua.Chunk prototypes
// shared across all actors in a Node, matching Skynet 3rd/lua/lauxlib.c:1341-1375.
// Cache mode (OFF/EXIST/ON) is owned per Lua service in its own State Registry,
// and missing files / searchpath misses are NEVER negatively cached.
type CodeCache struct {
	vfs *LayeredFS

	mu     sync.RWMutex
	chunks map[string]cachedChunk
}

func NewCodeCache(vfs *LayeredFS) *CodeCache {
	return &CodeCache{
		vfs:    vfs,
		chunks: make(map[string]cachedChunk),
	}
}

func (c *CodeCache) Clear() {
	c.mu.Lock()
	c.chunks = make(map[string]cachedChunk)
	c.mu.Unlock()
}

// LoadChunk returns a compiled immutable *moelua.Chunk for filename according to
// the caller service's CodeCacheMode and Lua loadfile mode ("bt", "t", "b").
func (c *CodeCache) LoadChunk(filename, loadMode string, cacheMode CodeCacheMode) (*moelua.Chunk, error) {
	if loadMode == "" {
		loadMode = "bt"
	}
	if cacheMode == CodeCacheOFF {
		return c.vfs.LoadChunkUncachedMode(filename, loadMode)
	}

	key := normalizeVFSPath(filename)
	if filepath.IsAbs(filename) {
		key = filename
	}

	c.mu.RLock()
	entry, ok := c.chunks[key]
	c.mu.RUnlock()
	if ok {
		if entry.isBinary && !strings.ContainsRune(loadMode, 'b') {
			return nil, fmt.Errorf("attempt to load a binary chunk (mode is '%s')", loadMode)
		}
		if !entry.isBinary && !strings.ContainsRune(loadMode, 't') {
			return nil, fmt.Errorf("attempt to load a text chunk (mode is '%s')", loadMode)
		}
		return entry.chunk, nil
	}

	if cacheMode == CodeCacheEXIST {
		return c.vfs.LoadChunkUncachedMode(filename, loadMode)
	}

	data, resolvedName, err := c.vfs.ReadFile(filename)
	if err != nil {
		return nil, err
	}
	ch, isBin, err := compileChunkBytes("@"+resolvedName, data, loadMode)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if existing, exists := c.chunks[key]; exists {
		ch = existing.chunk
	} else {
		c.chunks[key] = cachedChunk{chunk: ch, isBinary: isBin}
	}
	c.mu.Unlock()
	return ch, nil
}

// compileChunkBytes strips UTF-8 BOM, strips leading '#' shebang BEFORE binary
// signature detection (matching Lua 5.5 lauxlib.c:838-851 skipcomment -> LUA_SIGNATURE),
// enforces mode ('b'/'t'), and compiles preserving full debug metadata.
func compileChunkBytes(chunkName string, data []byte, mode string) (*moelua.Chunk, bool, error) {
	if mode == "" {
		mode = "bt"
	}
	// Strip UTF-8 BOM if present.
	if bytes.HasPrefix(data, []byte{0xEF, 0xBB, 0xBF}) {
		data = data[3:]
	}
	// Strip leading '#' shebang comment FIRST (matching lauxlib.c:skipcomment).
	hadComment := false
	if len(data) > 0 && data[0] == '#' {
		hadComment = true
		if idx := bytes.IndexByte(data, '\n'); idx >= 0 {
			data = data[idx+1:]
		} else {
			data = nil
		}
	}
	// Binary Lua 5.5 chunk check AFTER skipcomment (matching lauxlib.c:840).
	if len(data) >= 4 && data[0] == 0x1b && data[1] == 'L' && data[2] == 'u' && data[3] == 'a' {
		if !strings.ContainsRune(mode, 'b') {
			return nil, true, fmt.Errorf("attempt to load a binary chunk (mode is '%s')", mode)
		}
		ch, err := moelua.LoadChunk(data)
		return ch, true, err
	}
	if !strings.ContainsRune(mode, 't') {
		return nil, false, fmt.Errorf("attempt to load a text chunk (mode is '%s')", mode)
	}
	var src string
	if hadComment {
		// Restore newline to keep source line numbers aligned (lauxlib.c:839).
		src = "\n" + string(data)
	} else {
		src = string(data)
	}
	ch, err := moelua.Compile(chunkName, src)
	if err != nil {
		return nil, false, err
	}
	if ch == nil {
		return nil, false, errors.New("empty chunk")
	}
	return ch, false, nil
}
