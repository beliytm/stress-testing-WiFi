package main

import (
	"fmt"
	"line/core"
	_ "line/modules"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	// 📝 Инициализация логирования
	if err := core.InitLogger(); err != nil {
		fmt.Printf("❌ Ошибка инициализации логов: %v\n", err)
		os.Exit(1)
	}
	defer core.CloseLogger()
	
	// 📊 Инициализация монитора сети
	core.InitNetworkMonitor()

	core.InitEfficiencyMonitor()
	
	core.LogInfo("Программа запущена")
	
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println("  LINE - Тестирование сетевой нагрузки")
	fmt.Println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")
	fmt.Println()
	
	// Обработка Ctrl+C для корректного завершения
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	
	go func() {
		<-sigChan
		fmt.Print("\033[?1049l") // Вернуться в нормальный буфер
		fmt.Println("\n\n⚠️  Остановка программы...")
		core.LogInfo("Получен сигнал остановки (Ctrl+C)")
		core.StopAll()
		core.CloseLogger()
		os.Exit(0)
	}()
	
	// Запуск всех зарегистрированных модулей
	if err := core.RunAll(); err != nil {
		core.LogError("Ошибка выполнения: %v", err)
		fmt.Printf("❌ Ошибка: %v\n", err)
		os.Exit(1)
	}
	
	core.LogInfo("Программа завершена успешно")
}