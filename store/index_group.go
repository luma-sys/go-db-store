package store

import (
	"errors"
	"log/slog"
	"sync"
	"time"
)

const indexConcurrency = 8

var (
	indexSlots      = make(chan struct{}, indexConcurrency)
	requiredIndexes sync.WaitGroup
	allIndexes      sync.WaitGroup
	indexMu         sync.Mutex
	requiredErrs    []error
	pendingIndexes  int
	indexesStart    time.Time
)

// dispatchIndex runs ensure in the background. Only Unique failures reach WaitIndexes: they guard an invariant, the rest only cost performance.
func dispatchIndex(required bool, ensure func() error) {
	allIndexes.Add(1)
	if required {
		requiredIndexes.Add(1)
	}
	indexMu.Lock()
	if pendingIndexes == 0 {
		indexesStart = time.Now()
	}
	pendingIndexes++
	indexMu.Unlock()

	go func() {
		defer allIndexes.Done()
		if required {
			defer requiredIndexes.Done()
		}

		indexSlots <- struct{}{}
		err := ensure()
		<-indexSlots

		indexMu.Lock()
		defer indexMu.Unlock()
		if err != nil && required {
			requiredErrs = append(requiredErrs, err)
		} else if err != nil {
			slog.Default().Error("falha ao criar índice", "error", err)
		}
		if pendingIndexes--; pendingIndexes == 0 {
			slog.Default().Info("índices criados", "duration", time.Since(indexesStart))
		}
	}()
}

// WaitIndexes espera os índices Unique despachados até aqui e devolve o erro deles.
func WaitIndexes() error {
	requiredIndexes.Wait()
	indexMu.Lock()
	defer indexMu.Unlock()
	err := errors.Join(requiredErrs...)
	requiredErrs = nil
	return err
}
