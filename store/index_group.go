package store

import (
	"errors"
	"log/slog"
	"slices"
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

// isRequired: só o Unique garante invariante; os demais índices só custam performance.
func isRequired(def *IndexDefinition) bool {
	return def != nil && def.unique
}

// dispatchIndexes roda ensure em background; ensure devolve um erro por definição, na ordem de defs.
func dispatchIndexes(defs []*IndexDefinition, ensure func([]*IndexDefinition) []error) {
	required := slices.ContainsFunc(defs, isRequired)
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
		errs := ensure(defs)
		<-indexSlots

		indexMu.Lock()
		defer indexMu.Unlock()
		for i, err := range errs {
			if err == nil {
				continue
			}
			slog.Default().Error("falha ao criar índice", "error", err)
			if isRequired(defs[i]) {
				requiredErrs = append(requiredErrs, err)
			}
		}
		if pendingIndexes--; pendingIndexes == 0 {
			slog.Default().Info("índices em background concluídos", "duration", time.Since(indexesStart))
		}
	}()
}

// WaitIndexes espera os índices Unique despachados até aqui e devolve o erro deles.
// Chame depois de montar todos os stores: EnsureIndexes concorrente com a espera é uso indevido do WaitGroup.
func WaitIndexes() error {
	requiredIndexes.Wait()
	indexMu.Lock()
	defer indexMu.Unlock()
	err := errors.Join(requiredErrs...)
	requiredErrs = nil
	return err
}
