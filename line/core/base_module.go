package core

// 📌 Базовый интерфейс для всех модулей
type Module interface {
	Name() string        // Имя модуля
	Init() error        // Инициализация модуля
	Execute() error     // Запуск основной логики
	Stop()              // Остановка модуля
}