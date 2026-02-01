package core

import (
	"fmt"
	"sync"
)

// 📌 Хранилище зарегистрированных модулей
var (
	modules = make(map[string]Module)
	mu      sync.RWMutex
)

// RegisterModule регистрирует новый модуль в системе
func RegisterModule(m Module) {
	mu.Lock()
	defer mu.Unlock()
	modules[m.Name()] = m
	fmt.Printf("✓ Модуль '%s' зарегистрирован\n", m.Name())
}

// RunAll запускает все зарегистрированные модули
func RunAll() error {
	mu.RLock()
	defer mu.RUnlock()
	
	for name, module := range modules {
		fmt.Printf("→ Запуск модуля '%s'...\n", name)
		if err := module.Execute(); err != nil {
			return fmt.Errorf("ошибка в модуле '%s': %w", name, err)
		}
	}
	return nil
}

// StopAll останавливает все модули
func StopAll() {
	mu.RLock()
	defer mu.RUnlock()
	
	for _, module := range modules {
		module.Stop()
	}
}