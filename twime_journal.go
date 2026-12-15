package moex

import (
	"io"

	"github.com/tonymontanov/go-moex/internal/twime"
)

// TWIMEJournal хранит состояние протокола сертификационного прогона.
type TWIMEJournal = twime.Journal

// NewTWIMEJournal сохраняет операции и ответы в порядке обмена.
// Передать отдельный локальный writer на сессию. После закрытия клиента
// проверить Status и ошибку закрытия файла. Не вызывать клиент из Write.
func NewTWIMEJournal(w io.Writer) *TWIMEJournal { return twime.NewJournal(w) }
