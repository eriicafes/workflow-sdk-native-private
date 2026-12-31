// Package core runs the Workflow SDK native core's WebAssembly module on
// wazero. A session is one delivery: the host starts it on a Host with a
// DeliveryStart, carries out each Turn's actions and feeds their answers
// back, in the CBOR of the protocol package. A call session is one client write a Store World makes:
// the World starts it with a CallStart and answers the reads and the commit
// it asks for.
//
// New loads the embedded module, and Load loads another build. Both cache
// the compiled module on disk (Load). The module compresses payloads with
// the zstd it imports, which this package answers with
// klauspost/compress.
package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	goruntime "runtime"
	"runtime/debug"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/experimental"
)

// Core is the core's module, compiled once. Each Instance of it runs one
// delivery at a time.
type Core struct {
	runtime  wazero.Runtime
	compiled wazero.CompiledModule
	cache    wazero.CompilationCache
}

// An Option configures how Load and New compile the module.
type Option func(*options)

type options struct {
	cacheDir string
	noCache  bool
}

// WithCacheDir caches the compiled module in dir, in place of the default
// directory.
func WithCacheDir(dir string) Option {
	return func(o *options) { o.cacheDir, o.noCache = dir, false }
}

// WithoutCache compiles the module on every Load, caching nothing.
func WithoutCache() Option {
	return func(o *options) { o.noCache = true }
}

// Load compiles the core's module.
//
// The compiled module is cached on disk, so a process compiles it only
// when no process has: by default in workflow-sdk-native/<module hash>
// under os.UserCacheDir, or in the directory WithCacheDir names.
// WithoutCache turns the cache off. Processes share a cache directory
// safely: each writes the compiled module to a temporary file and renames
// it into place. A directory Load can't write to is read from only when
// it holds compiled modules, so a read-only cache serves the module it
// holds and an empty one costs no failed write. When the directory can't
// be used, Load compiles without it.
func Load(ctx context.Context, module []byte, opts ...Option) (*Core, error) {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	if !o.noCache {
		if o.cacheDir == "" {
			o.cacheDir = defaultCacheDir(module)
		}
		if o.cacheDir != "" {
			if cache, err := wazero.NewCompilationCacheWithDir(o.cacheDir); err == nil {
				if cacheUsable(o.cacheDir) {
					if core, err := compile(ctx, module, cache); err == nil {
						return core, nil
					}
				}
				cache.Close(ctx)
			}
		}
	}
	return compile(ctx, module, nil)
}

// cacheUsable reports whether Load compiles with the cache in dir: when
// it can create a file in dir, or when dir holds a compiled module for
// this platform. wazero writes a module it compiles to the cache and
// fails the compile when the write fails, so a directory it can't write to
// is used only to read a module already there.
func cacheUsable(dir string) bool {
	if file, err := os.CreateTemp(dir, ".probe-*"); err == nil {
		file.Close()
		os.Remove(file.Name())
		return true
	}
	platforms, _ := filepath.Glob(filepath.Join(dir, "wazero-*-"+goruntime.GOARCH+"-"+goruntime.GOOS))
	for _, platform := range platforms {
		entries, _ := os.ReadDir(platform)
		for _, entry := range entries {
			if entry.Type().IsRegular() && filepath.Ext(entry.Name()) != ".tmp" {
				return true
			}
		}
	}
	return false
}

// compile compiles module in a new runtime, with cache when it isn't nil.
func compile(ctx context.Context, module []byte, cache wazero.CompilationCache) (*Core, error) {
	config := wazero.NewRuntimeConfig()
	if cache != nil {
		config = config.WithCompilationCache(cache)
	}
	runtime := wazero.NewRuntimeWithConfig(ctx, config)
	if err := instantiateZstd(ctx, runtime); err != nil {
		runtime.Close(ctx)
		return nil, fmt.Errorf("instantiate the core's zstd: %w", err)
	}
	// With several workers wazero fails the compile when its context is
	// canceled, and with one it doesn't look, so the context is one that is
	// never canceled: Load finishes with any number.
	compileCtx := experimental.WithCompilationWorkers(context.WithoutCancel(ctx), compileWorkers())
	compiled, err := runtime.CompileModule(compileCtx, module)
	if err != nil {
		runtime.Close(ctx)
		return nil, fmt.Errorf("compile the core: %w", err)
	}
	return &Core{runtime: runtime, compiled: compiled, cache: cache}, nil
}

// maxCompileWorkers bounds the goroutines that compile the module, since
// each adds about 8 MB to the peak memory of a Load.
const maxCompileWorkers = 4

// compileMemory is the memory limit (GOMEMLIMIT) below which one goroutine
// compiles the module: a process with a lower one has little memory to
// spare, and several workers go over the limit or collect garbage to stay
// under it.
const compileMemory = 128 << 20

// compileWorkers returns how many goroutines compile the module: one fewer
// than GOMAXPROCS, within the bounds above. The compiled code, and so what
// the cache holds, is the same for any number.
//
// Go rounds a container's CPU limit up to GOMAXPROCS, and to at least 2, so
// one fewer is what the container has all of. Workers that share a
// processor compile slower than one goroutine. It also leaves a processor
// to the rest of the program, which may be starting.
func compileWorkers() int {
	if debug.SetMemoryLimit(-1) < compileMemory {
		return 1
	}
	return min(max(goruntime.GOMAXPROCS(0)-1, 1), maxCompileWorkers)
}

// defaultCacheDir returns workflow-sdk-native/<module hash> under the
// user's cache directory, or "" when there is none.
func defaultCacheDir(module []byte) string {
	dir, err := os.UserCacheDir()
	if err != nil {
		return ""
	}
	hash := sha256.Sum256(module)
	return filepath.Join(dir, "workflow-sdk-native", hex.EncodeToString(hash[:8]))
}

// Close releases the core and every instance of it.
func (c *Core) Close(ctx context.Context) error {
	err := c.runtime.Close(ctx)
	if c.cache != nil {
		err = errors.Join(err, c.cache.Close(ctx))
	}
	return err
}

// Instance is an instance of the core's module. It is not safe for
// concurrent use.
type Instance struct {
	module api.Module
	memory api.Memory
	fns    struct {
		version, new, start, feed, command, stepCommand, free, alloc, dealloc api.Function
		callNew, callStart, callSend, callFree                                api.Function
		pureNew, pureCall                                                     api.Function
		hostNew, hostDescribe, hostFree                                       api.Function
		// panicMessage reads the message of the panic a call trapped on.
		panicMessage api.Function
	}
	// hosts are the hosts the module holds, the one used longest ago first.
	hosts []describedHost
	// pure is the instance's pure session, made on its first pure call.
	pure uint32
	// input is a buffer in the module's memory that inputs are written to,
	// grown as needed.
	input    uint32
	inputCap uint32
	stack    []uint64
}

// Instantiate returns a new instance of the core.
func (c *Core) Instantiate(ctx context.Context) (*Instance, error) {
	module, err := c.runtime.InstantiateModule(ctx, c.compiled, wazero.NewModuleConfig().WithName(""))
	if err != nil {
		return nil, fmt.Errorf("instantiate the core: %w", err)
	}
	instance := &Instance{module: module, memory: module.Memory(), stack: make([]uint64, 4)}
	for name, fn := range map[string]*api.Function{
		"wdk_protocol_version":      &instance.fns.version,
		"wdk_host_new":              &instance.fns.hostNew,
		"wdk_host_describe":         &instance.fns.hostDescribe,
		"wdk_host_free":             &instance.fns.hostFree,
		"wdk_delivery_new":          &instance.fns.new,
		"wdk_delivery_start":        &instance.fns.start,
		"wdk_delivery_feed":         &instance.fns.feed,
		"wdk_delivery_command":      &instance.fns.command,
		"wdk_delivery_step_command": &instance.fns.stepCommand,
		"wdk_delivery_free":         &instance.fns.free,
		"wdk_call_new":              &instance.fns.callNew,
		"wdk_call_start":            &instance.fns.callStart,
		"wdk_call_send":             &instance.fns.callSend,
		"wdk_call_free":             &instance.fns.callFree,
		"wdk_pure_new":              &instance.fns.pureNew,
		"wdk_pure_call":             &instance.fns.pureCall,
		"wdk_alloc":                 &instance.fns.alloc,
		"wdk_free":                  &instance.fns.dealloc,
	} {
		if *fn = module.ExportedFunction(name); *fn == nil {
			module.Close(ctx)
			return nil, fmt.Errorf("the core does not export %s", name)
		}
	}
	instance.fns.panicMessage = module.ExportedFunction("wdk_panic_message")
	return instance, nil
}

// ProtocolVersion returns the worker protocol version the module speaks.
func (i *Instance) ProtocolVersion(ctx context.Context) (uint32, error) {
	if err := i.fns.version.CallWithStack(ctx, i.stack); err != nil {
		return 0, err
	}
	return uint32(i.stack[0]), nil
}

// Host describes a host that deliveries start on: its World, and the
// workflows and steps it registered. An instance reads the description once,
// however many deliveries start on it, so a program makes a Host for each
// description it has and starts every delivery on it. It is safe for
// concurrent use.
type Host struct {
	encoded []byte
}

// NewHost returns the host an encoded Host message describes. It keeps
// encoded.
func NewHost(encoded []byte) *Host {
	return &Host{encoded: encoded}
}

// Encoded returns the encoded Host message, not to be changed.
func (h *Host) Encoded() []byte {
	return h.encoded
}

// maxHosts is how many hosts an instance keeps: a process has one or two,
// and one more for each World and registry it serves.
const maxHosts = 8

type describedHost struct {
	host   *Host
	handle uint32
}

// host returns the handle of host in the module, describing it on its first
// use. The deliveries started on a host go on when it is freed.
func (i *Instance) host(ctx context.Context, host *Host) (uint32, error) {
	for at, described := range i.hosts {
		if described.host == host {
			i.hosts = append(append(i.hosts[:at], i.hosts[at+1:]...), described)
			return described.handle, nil
		}
	}
	i.stack[0] = 0
	if err := i.fns.hostNew.CallWithStack(ctx, i.stack); err != nil {
		return 0, err
	}
	handle := uint32(i.stack[0])
	if handle == 0 {
		return 0, errors.New("the core refused the host's format")
	}
	if _, err := i.call(ctx, handle, i.fns.hostDescribe, host.encoded); err != nil {
		i.freeHost(ctx, handle)
		return 0, fmt.Errorf("describe the host: %w", err)
	}
	if len(i.hosts) == maxHosts {
		if err := i.freeHost(ctx, i.hosts[0].handle); err != nil {
			return 0, err
		}
		i.hosts = i.hosts[1:]
	}
	i.hosts = append(i.hosts, describedHost{host: host, handle: handle})
	return handle, nil
}

func (i *Instance) freeHost(ctx context.Context, handle uint32) error {
	i.stack[0] = uint64(handle)
	return i.fns.hostFree.CallWithStack(ctx, i.stack)
}

// Start starts a delivery on host from an encoded DeliveryStart and returns
// the encoded first Turn. Free the session when the delivery is over.
func (i *Instance) Start(ctx context.Context, host *Host, start []byte) (*Session, []byte, error) {
	described, err := i.host(ctx, host)
	if err != nil {
		return nil, nil, err
	}
	i.stack[0] = 0
	if err := i.fns.new.CallWithStack(ctx, i.stack); err != nil {
		return nil, nil, err
	}
	session := &Session{instance: i, handle: uint32(i.stack[0])}
	if session.handle == 0 {
		return nil, nil, errors.New("the core refused the session's format")
	}
	next, err := i.call(ctx, session.handle, i.fns.start, start, described)
	if err != nil {
		session.Free(ctx)
		return nil, nil, err
	}
	return session, next, nil
}

// StartCall starts a call session, a client's write decided on a Store,
// from an encoded CallStart and returns the encoded first CallNext. Free
// the session when the call is done.
func (i *Instance) StartCall(ctx context.Context, start []byte) (*CallSession, []byte, error) {
	i.stack[0] = 0
	if err := i.fns.callNew.CallWithStack(ctx, i.stack); err != nil {
		return nil, nil, err
	}
	session := &CallSession{instance: i, handle: uint32(i.stack[0])}
	if session.handle == 0 {
		return nil, nil, errors.New("the core refused the session's format")
	}
	next, err := session.call(ctx, i.fns.callStart, start)
	if err != nil {
		session.Free(ctx)
		return nil, nil, err
	}
	return session, next, nil
}

// Pure answers an encoded PureCall, one of the core's pure functions, with
// its encoded PureReply.
func (i *Instance) Pure(ctx context.Context, call []byte) ([]byte, error) {
	if i.pure == 0 {
		i.stack[0] = 0
		if err := i.fns.pureNew.CallWithStack(ctx, i.stack); err != nil {
			return nil, err
		}
		if i.pure = uint32(i.stack[0]); i.pure == 0 {
			return nil, errors.New("the core refused the session's format")
		}
	}
	return i.call(ctx, i.pure, i.fns.pureCall, call)
}

// MemorySize returns the size of the instance's memory in bytes. The
// memory grows to hold what the core holds at once and never shrinks: the
// core's allocator reuses memory freed in it, but WebAssembly memory can't
// be given back, so the size is the instance's high-water mark.
func (i *Instance) MemorySize() uint32 {
	return i.memory.Size()
}

// Close releases the instance.
func (i *Instance) Close(ctx context.Context) error {
	return i.module.Close(ctx)
}

// reserve grows the input buffer to hold size bytes.
func (i *Instance) reserve(ctx context.Context, size uint32) error {
	if size <= i.inputCap {
		return nil
	}
	if i.input != 0 {
		i.stack[0], i.stack[1] = uint64(i.input), uint64(i.inputCap)
		if err := i.fns.dealloc.CallWithStack(ctx, i.stack); err != nil {
			return err
		}
		i.input, i.inputCap = 0, 0
	}
	capacity := max(size, 4096)
	i.stack[0] = uint64(capacity)
	if err := i.fns.alloc.CallWithStack(ctx, i.stack); err != nil {
		return err
	}
	i.input, i.inputCap = uint32(i.stack[0]), capacity
	return nil
}

// Session is one delivery in an instance.
type Session struct {
	instance *Instance
	handle   uint32
}

// Feed feeds the session an encoded Feed of answers and returns the
// encoded next Turn.
func (s *Session) Feed(ctx context.Context, feed []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.feed, feed)
}

// Command answers a Command the workflow sent while a Replay is
// outstanding, and returns the encoded CommandReply.
func (s *Session) Command(ctx context.Context, command []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.command, command)
}

// StepCommand answers a StepCommand a running step sent, and returns the
// encoded CommandReply.
func (s *Session) StepCommand(ctx context.Context, command []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.stepCommand, command)
}

// Free frees the session.
func (s *Session) Free(ctx context.Context) error {
	s.instance.stack[0] = uint64(s.handle)
	return s.instance.fns.free.CallWithStack(ctx, s.instance.stack)
}

// call writes input to the instance's input buffer, calls fn with the
// session, and returns a copy of its reply.
func (s *Session) call(ctx context.Context, fn api.Function, input []byte) ([]byte, error) {
	return s.instance.call(ctx, s.handle, fn, input)
}

// CallSession is one client write in an instance, decided on a Store.
type CallSession struct {
	instance *Instance
	handle   uint32
}

// Send answers the session's read or commit with an encoded StoreAnswer
// and returns the encoded CallNext.
func (s *CallSession) Send(ctx context.Context, answer []byte) ([]byte, error) {
	return s.call(ctx, s.instance.fns.callSend, answer)
}

// Free frees the session.
func (s *CallSession) Free(ctx context.Context) error {
	s.instance.stack[0] = uint64(s.handle)
	return s.instance.fns.callFree.CallWithStack(ctx, s.instance.stack)
}

func (s *CallSession) call(ctx context.Context, fn api.Function, input []byte) ([]byte, error) {
	return s.instance.call(ctx, s.handle, fn, input)
}

// call writes input to the instance's input buffer, calls fn with a
// session's or host's handle, args and the input, and returns a copy of its reply. fn returns where its
// output is, the address in the low 32 bits and the length in the high 32:
// a status byte, then the reply or the error.
func (i *Instance) call(ctx context.Context, handle uint32, fn api.Function, input []byte, args ...uint32) ([]byte, error) {
	if err := i.reserve(ctx, uint32(len(input))); err != nil {
		return nil, err
	}
	if !i.memory.Write(i.input, input) {
		return nil, errors.New("write input out of range")
	}
	i.stack[0] = uint64(handle)
	at := 1
	for _, arg := range args {
		i.stack[at] = uint64(arg)
		at++
	}
	i.stack[at], i.stack[at+1] = uint64(i.input), uint64(len(input))
	if err := fn.CallWithStack(ctx, i.stack); err != nil {
		if message := i.panicked(ctx); message != "" {
			return nil, &StatusError{Status: StatusPanic, Message: message}
		}
		return nil, err
	}
	pointer, length := uint32(i.stack[0]), uint32(i.stack[0]>>32)
	view, ok := i.memory.Read(pointer, length)
	if !ok || length == 0 {
		return nil, errors.New("read output out of range")
	}
	if status := view[0]; status != 0 {
		return nil, &StatusError{Status: int32(status), Message: string(view[1:])}
	}
	return append([]byte(nil), view[1:]...), nil
}

// panicked returns the message of the panic the last call trapped on, or
// "" when it did not panic.
func (i *Instance) panicked(ctx context.Context) string {
	if i.fns.panicMessage == nil {
		return ""
	}
	results, err := i.fns.panicMessage.Call(ctx)
	if err != nil || len(results) == 0 {
		return ""
	}
	message, ok := i.memory.Read(uint32(results[0]), uint32(results[0]>>32))
	if !ok {
		return ""
	}
	return string(message)
}

// StatusPanic is the status of a call the core panicked in.
const StatusPanic = 4

// StatusError is a call the core refused, with its status and message.
type StatusError struct {
	Status  int32
	Message string
}

// Error returns the status and message.
func (e *StatusError) Error() string {
	return fmt.Sprintf("core status %d: %s", e.Status, e.Message)
}
