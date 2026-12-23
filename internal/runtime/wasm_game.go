package runtime

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"

	"github.com/bymiti/mtserver/internal/contract"
	"github.com/bymiti/mtserver/internal/protocol"
)

// wasmModule is a WASM game's compiled module, which every instance of the
// game starts from.
type wasmModule struct {
	compiled wazero.CompiledModule
}

// runWASM loads the version's module, trying again while it fails, and
// keeps it until the version stops, then frees it. The game closes the
// version's rooms before it stops.
func (v *version) runWASM() {
	ctx := v.ctx
	delay := v.cfg().RestartDelay
	for {
		err := v.loadWASM(ctx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		v.log.Error("WASM module did not load", "module", v.spec.WASM, "err", err)
		if v.strict {
			v.err = err
			return
		}
		t := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		}
		delay = min(delay*2, v.cfg().MaxRestartDelay)
	}
	<-ctx.Done()
	v.g.mu.Lock()
	mod := v.module
	v.module = nil
	v.g.mu.Unlock()
	_ = mod.compiled.Close(context.Background())
}

// loadWASM compiles the version's module and asks an instance of it to
// describe the game, so a module that cannot run fails before any room.
func (v *version) loadWASM(ctx context.Context) error {
	engine, err := v.g.rt.wasmEngine()
	if err != nil {
		return err
	}
	code, err := os.ReadFile(v.spec.WASM)
	if err != nil {
		return err
	}
	compiled, err := engine.r.CompileModule(ctx, code)
	if err != nil {
		return fmt.Errorf("compiling: %w", err)
	}
	mod := &wasmModule{compiled: compiled}
	info, err := v.describeWASM(ctx, mod)
	if err != nil {
		_ = compiled.Close(context.Background())
		return err
	}
	v.g.mu.Lock()
	v.module, v.info = mod, info
	v.g.mu.Unlock()
	v.markReady()
	v.log.Info("WASM game loaded", "module", v.spec.WASM, "game_version", info.version,
		"state_version", info.stateVersion, "tick", info.tick)
	return nil
}

// describeWASM checks the module's exports and asks a throwaway instance
// of it who the game is.
func (v *version) describeWASM(ctx context.Context, mod *wasmModule) (gameInfo, error) {
	exports := mod.compiled.ExportedFunctions()
	if f := exports[wasmInit]; f == nil || len(f.ParamTypes()) != 0 || len(f.ResultTypes()) != 0 {
		return gameInfo{}, fmt.Errorf("the module does not export %s(); build it as a WASI reactor (-buildmode=c-shared)", wasmInit)
	}
	if f := exports[wasmEvent]; f == nil || !slices.Equal(f.ParamTypes(), []api.ValueType{api.ValueTypeI32}) || len(f.ResultTypes()) != 0 {
		return gameInfo{}, fmt.Errorf("the module does not export %s(i32); rebuild it with the current SDK", wasmEvent)
	}
	in, err := v.instantiate(mod, 0)
	if err != nil {
		return gameInfo{}, err
	}
	defer in.close()
	cctx, cancel := context.WithTimeout(ctx, v.cfg().CallTimeout)
	defer cancel()
	body, err := in.call(cctx, protocol.Target{}, contract.Describe,
		map[string]any{"versions": []any{contract.Version}})
	return v.g.parseInfo(body, err)
}

// instantiate starts an instance of mod for room id, 0 for none.
func (v *version) instantiate(mod *wasmModule, id uint64) (*instance, error) {
	g := v.g
	in := &instance{g: g, roomID: id}
	cfg := wazero.NewModuleConfig().
		WithName(""). // instances of one module run side by side
		WithStartFunctions(wasmInit).
		WithSysWalltime().WithSysNanotime().WithNanosleep(in.sleep).
		WithRandSource(rand.Reader).
		WithStdout(os.Stdout).WithStderr(os.Stderr)
	for _, kv := range v.spec.Env {
		k, v, _ := strings.Cut(kv, "=")
		cfg = cfg.WithEnv(k, v)
	}
	cfg = cfg.WithEnv(contract.EnvGameName, g.name)
	ctx, cancel := context.WithTimeout(context.Background(), g.rt.cfg.StartTimeout)
	defer cancel()
	in.wake = ctx.Done()
	engine, err := g.rt.wasmEngine()
	if err != nil {
		return nil, err
	}
	m, err := engine.r.InstantiateModule(ctx, mod.compiled, cfg)
	in.wake = nil
	if err != nil {
		return nil, fmt.Errorf("starting an instance: %w", err)
	}
	in.mod, in.fn = m, m.ExportedFunction(wasmEvent)
	return in, nil
}

// storeCall answers a WASM game's store API request. A request that names
// a game must name this one, so a game writes only its own namespace and
// records only its own matches. Player records, shared by every game, and
// match records read by ID name no game, so every game reaches them, as a
// game process does through the store socket.
func (g *game) storeCall(ctx context.Context, name string, body any) (any, error) {
	if args, ok := body.(map[string]any); ok {
		if game, ok := args["game"]; ok && game != g.name {
			return nil, protocol.ErrorBody{Code: protocol.CodeForbidden, Text: "a game reaches only its own namespace"}
		}
	}
	if g.rt.cfg.Store == nil {
		return nil, protocol.ErrorBody{Code: protocol.CodeInternal, Text: "the store is not available"}
	}
	return g.rt.cfg.Store.Call(ctx, name, body)
}
