package core

import (
	"bytes"
	"context"
	"math"
	"os"
	"path/filepath"
	goruntime "runtime"
	"runtime/debug"
	"testing"

	"github.com/tetratelabs/wazero"
)

// The module compiles to the same code, cached under the same name, with
// any number of workers, so processes with different ones share a cache.
func TestCompileWorkers(t *testing.T) {
	ctx := context.Background()
	module := embeddedModule(t)

	// One goroutine, as wazero compiles without the option.
	single := t.TempDir()
	cache, err := wazero.NewCompilationCacheWithDir(single)
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close(ctx)
	runtime := wazero.NewRuntimeWithConfig(ctx, wazero.NewRuntimeConfig().WithCompilationCache(cache))
	defer runtime.Close(ctx)
	if _, err := runtime.CompileModule(ctx, module); err != nil {
		t.Fatal(err)
	}
	wantName, want := cachedModule(t, single)

	setMemoryLimit(t, math.MaxInt64)
	for _, procs := range []int{1, 3, 16} {
		setMaxProcs(t, procs)
		dir := t.TempDir()
		core, err := Load(ctx, module, WithCacheDir(dir))
		if err != nil {
			t.Fatal(err)
		}
		core.Close(ctx)
		name, got := cachedModule(t, dir)
		if name != wantName {
			t.Errorf("GOMAXPROCS %d cached %s, one goroutine %s", procs, name, wantName)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("GOMAXPROCS %d compiled the module to other code than one goroutine", procs)
		}
	}
}

// Load finishes when its context is canceled, with one worker and with
// several.
func TestLoadCanceled(t *testing.T) {
	module := embeddedModule(t)
	setMemoryLimit(t, math.MaxInt64)
	for _, procs := range []int{1, 4} {
		setMaxProcs(t, procs)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		core, err := Load(ctx, module, WithoutCache())
		if err != nil {
			t.Fatalf("GOMAXPROCS %d: %v", procs, err)
		}
		core.Close(context.Background())
	}
}

// GOMAXPROCS decides how many goroutines compile the module, and a low
// memory limit leaves one.
func TestCompileWorkerCount(t *testing.T) {
	setMemoryLimit(t, math.MaxInt64)
	for procs, want := range map[int]int{1: 1, 2: 1, 3: 2, 4: 3, 5: 4, 16: 4} {
		setMaxProcs(t, procs)
		if workers := compileWorkers(); workers != want {
			t.Errorf("%d workers with GOMAXPROCS %d, want %d", workers, procs, want)
		}
	}
	setMaxProcs(t, 4)
	setMemoryLimit(t, compileMemory-1)
	if workers := compileWorkers(); workers != 1 {
		t.Errorf("%d workers under the limit", workers)
	}
	setMemoryLimit(t, compileMemory)
	if workers := compileWorkers(); workers != 3 {
		t.Errorf("%d workers at the limit", workers)
	}
}

// embeddedModule returns the embedded module, and skips the test when there
// is none.
func embeddedModule(t *testing.T) []byte {
	t.Helper()
	module, err := Module()
	if err != nil {
		t.Skip(err)
	}
	return module
}

// setMaxProcs sets GOMAXPROCS for the rest of the test.
func setMaxProcs(t *testing.T, procs int) {
	t.Helper()
	before := goruntime.GOMAXPROCS(procs)
	t.Cleanup(func() { goruntime.GOMAXPROCS(before) })
}

// setMemoryLimit sets the Go runtime's memory limit for the rest of the
// test.
func setMemoryLimit(t *testing.T, limit int64) {
	t.Helper()
	before := debug.SetMemoryLimit(limit)
	t.Cleanup(func() { debug.SetMemoryLimit(before) })
}

// cachedModule returns the name and content of the one module cached in
// dir.
func cachedModule(t *testing.T, dir string) (string, []byte) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "wazero-*", "*"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("cached modules %v: %v", paths, err)
	}
	content, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Base(paths[0]), content
}
