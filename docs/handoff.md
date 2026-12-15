# go-moex — handoff

Living document. Updated after every significant task (architecture change,
module addition, refactor) per project convention — see repository root
`AGENTS`/chat history. Read this before touching FORTS internals; most
"why is this weird" questions are answered here rather than re-litigated
in code comments.

## 15 декабря 2026 — снимок ставок FEERATE

Добавлены ReadFuturesRate и отдельный клиент cmd/plaza-feerate с тегом cgate. Снимок привязан к инструменту и торговому дню. Порядок запуска и ограничения описаны в docs/plaza-private.md. Нативное декодирование d26.2 проверено на синтетических данных. Доступность подписки на полигоне ещё не проверена.

## 15 декабря 2026 — проверка денежных ревизий PART

Replica проверяет монотонность и однозначность денежных ревизий выбранного раздела на commit. При конфликте чтение прекращается до получения новой реплики. Регрессия воспроизведена на искусственных событиях в TestFundsCommitConsistency. Подтверждения конфликта на биржевом потоке нет. Порядок восстановления описан в plaza-private.md.

## 12 декабря 2026 — восстановление SIMBA в forts.BookSession

После перехода к следующему пропуску приёмник даёт линии B свой интервал
`GapTimeout`. Replay запрашивается отдельно для каждого разрыва. При
переполнении учитывается самый ранний из уже сохранённых и нового пакетов.
После смены нумерации результат предыдущего запроса игнорируется.

После общей потери для каждой подписанной книги нужен полный снимок с
`LastMsgSeqNumProcessed` не ниже последнего потерянного номера. Повтор
начала цикла с тем же `SendingTime` не завершает проверку. Пропуск внутри
цикла требует нового цикла. Если инструмент не появляется в снимках,
приёмник может остаться включённым до очистки книг или смены нумерации.
Состояние `BookLive` само по себе не подтверждает свежесть всех источников.

Регрессии и проверка входа без перестановки в `forts/feed_recovery_test.go`.
Время таймеров задаёт `testing/synctest`, Replay имитируется в памяти.

## 12 декабря 2026 — контроль свежести и восстановлений FAST

В режиме UDP флаг `-metrics-listen 127.0.0.1:9815` включает HTTP GET
`/metrics` в текстовом формате Prometheus. По умолчанию порт закрыт.
Разрешён только числовой адрес loopback. Вместе с `-pcap` флаг отклоняется.
Для встраивания в другой процесс передайте в `fast.Config.Metrics`
реализацию `moex.CounterFactory`. На каждый инструмент нужен отдельный
наблюдатель. При общей фабрике счётчики одного рынка суммируются.

Префикс серий — `moex_asts_fast_`. Метки ограничены рынком, каналом,
линией и состоянием. Счётчики создаются один раз и переживают сброс.

| Серии | Значение |
|---|---|
| `packets_total`, `line_up` | Датаграммы на входе декодера, включая копии, и живость каждой линии. Повтор на той же линии не продлевает срок. |
| `gaps_total`, `missing_total` | Разрывы последовательности после объединения A/B и количество пропущенных номеров. |
| `resets_total`, `expirations_total`, `failures_total` | Сбросы при молчании, истечения подтверждённого W, терминальные ошибки обработки или чтения. |
| `recovering`, `recovery_elapsed_seconds` | Незавершённое восстановление после разрыва OLR и время от первого такого разрыва. |
| `recoveries_total`, `recovery_seconds_total`, `recovery_aborts_total` | Успешные повторные сверки, их суммарное время и прерывания из-за сброса или ошибки. Отмена процесса оператором сюда не входит. |
| `poll_timestamp_seconds`, `poll_fresh`, `state`, `pending_packets` | Время последнего опроса, свежесть, последнее состояние и размер окна перестановки. |
| `book_available`, `snapshot_age_seconds`, `unverified_reports` | Доступность книги, возраст W и число обновлений, ещё не проверенных по W. Два последних значения только при доступной книге. |

Время приёма фиксируется до очереди UDP. Поле JSON `book.valid_until`
ограничено сроком снимка и временем потери последней линии любого
обязательного канала. Это верхняя граница. Новое событие или ошибка может
закрыть публикацию раньше. При чтении метрик срок проверяется заново.
После двух периодов без опроса `poll_fresh` и `book_available` равны нулю,
детали устаревшего состояния исключаются. Исчезновение самого наблюдателя
нужно контролировать отдельно по доступности HTTP.

Поле JSON `recoveries` считает новые базы после потери обновлений
инструмента. Счётчик `recoveries_total` закрывает интервал от первого
разрыва общего OLR до повторного подтверждения, даже если пропуск не касался
инструмента. У MGNT в модели с потерей 4146478 на обеих линиях пришла
новая база, но после неё запись не содержит подтверждения. По истечении
таймера тест фиксирует одно прерывание и ноль успешных восстановлений.

## 12 декабря 2026 — потоковый наблюдатель ASTS FAST

Пакет `asts/fast` и команда `asts-fast-watch` работают с одной парой режим/бумага.
Торговых вызовов нет. Команда выдаёт JSON по строкам. Для двух публичных
архивов в D используется время приёма из PCAP, включая паузы между пакетами.

```sh
export GOWORK=off GOPROXY=off
research-run -- go run ./cmd/asts-fast-watch -market currency -board CETS -symbol GLDRUB_TOM -pcap "$D/dump-cur_09_45-10_15.cap.gz"
research-run -- go test -race -v -count=1 ./cmd/asts-fast-watch -run '^TestPublished' -args -asts-currency-pcap "$D/dump-cur_09_45-10_15.cap.gz" -asts-equity-pcap "$D/dump-eq_09_49-10_05.pcap.gz"
go test -race -v -count=5 -tags integration ./asts/fast -run '^TestLoopback$'
```

В режиме UDP на Linux параметр `-groups` заменяет `-pcap`. Это JSON-массив
из восьми объектов с полями `channel` (OLR, OLS, IDF, ISF), `line` (A, B),
`group` (многоадресный IPv4 с портом), `source` (IPv4 источника),
`interface` (локальный интерфейс). Адреса и версию шаблонов обоих рынков
нужно сверить с конкретным полигоном. Назначение роли переадресует пакеты
в декодер профиля Production2. Автоматического выбора сети и профиля нет.
Тест под Linux использует только lo, TTL 0 и сигналы активности. На общем
порту группы разделяет привязка сокета к адресу группы с отключённым
IP_MULTICAST_ALL. Это также относится к приёмнику SSM для SIMBA.

У `New` один последовательный владелец, он вызывает `Feed` для датаграмм
и `Poll` по таймеру даже при отсутствии трафика. `Run` делает это сам.
Настройки команды для экспериментов — 100 мс на перестановку, 15 с
до потери канала, 5 мин на срок действия полного снимка, допустимая
задержка 3 с, опережение 1 с, опрос раз в секунду. Для площадки их
нужно измерить. Окно ограничено 16 384 пакетами и 8 МиБ исходных данных.
Для поздних копий хранятся хеши последних 16 384 пакетов.

Публикация возможна после полного IDF, подходящего статуса инструмента
в ISF, новой базы W и независимой сверки изменений по следующему W.
В `verified` книга соответствует W, в `tracking` на копию применён хвост
до `report`, сверенный номер остаётся в `verified_report`. Остальные
состояния не содержат книги. При потере обеих линий любого канала
наблюдатель сбрасывает и справочник, и фазу, и книгу. Одни heartbeat
доступность книги не восстанавливают. Если новый статус инструмента
не приходит, публикация остаётся закрытой. Противоречие копий, время
вне допуска, пропуск IDF/ISF, несходящаяся сверка, переполнение или
ошибка чтения завершают сеанс. После завершения Run или команды
потребитель обязан снять прежнюю книгу независимо от последней строки.

На записи валюты в тесте B моделируется копированием A. При потере
45992 на A получен отчёт 4722 с B. При потере 46005 на обеих линиях
публикация возобновилась только после повторной сверки на 7641.
По реальным независимым A/B приёмка пока не проводилась.

## 12 декабря 2026 — смена фаз и повторная сверка ASTS

`-reference` строит историю `Reference.Phase` в порядке объединённой записи.
[Сообщение f](https://ftp.moex.com/pub/FAST/ASTS/docs/ENG_Market_Data_Multicast_User_Guide_Ver_5_1.pdf#page=50)
описывает бумагу и режим. [Сообщение h](https://ftp.moex.com/pub/FAST/ASTS/docs/ENG_Market_Data_Multicast_User_Guide_Ver_5_1.pdf#page=51)
описывает рынок. Код 100 сообщает о соединении. Он не подтверждает нормальную
фазу инструмента. При 103 разбор прерывается, новый разбор должен начаться
с пустой книгой и справочником. Канал данных реального времени не поднимался.

Для этого архивного профиля нужны N/17 в последнем полном справочнике IDF
и в событии бумаги, отсутствие активного аукциона, закрытия сессии и потери
связи. По умолчанию подтверждения нет. После смены этих условий, шага, лота
или валют, потери фрагмента или разрыва OLR полная книга с кодами 17/100
становится новой базой. Для подтверждения нужен следующий полный W с ростом
RptSeq и совпадением всех заявок после применения изменений. Событие во время
сборки исключает такой W. При равном времени данные разных каналов не доказывают
предшествование. Неизменившийся повтор справочника новую сверку не запускает.

`-observation` включает время первого фрагмента `snapshot_at`, время завершения
сверки по последнему фрагменту `verified_at`, переходы `phase_history` и состояние
на конце записи `end_state`. У MGNT за подтверждённым W следует пропуск общего
потока 4447829. Итог waiting, снимок исторический. У GLDRUB_TOM итог verified.
Оба документа исключают все обновления после последнего W из книги.
При восстановлении пропущенного RptSeq экспорт остаётся запрещён. Отчёт
`-recover` сохраняет каждую новую базу и первое подтверждение в RecoveryHistory.

Проверка полных записей и модельной B с управляемой потерей пакета использует
те же файлы в D, что и команды экспорта ниже.

```sh
GOWORK=off GOPROXY=off research-run -- go test -race -v -count=1 ./cmd/asts-fast-review -run '^TestPublished(Pair|Phases)$' -args -asts-currency-pcap "$D/dump-cur_09_45-10_15.cap.gz" -asts-equity-pcap "$D/dump-eq_09_49-10_05.pcap.gz"
```

## 12 декабря 2026 — архивное наблюдение ASTS

Для воспроизведения укажите в D каталог публичных записей из раздела ниже.
Команды выдают по одному документу профиля `asts-replay-v1` для сборки MOEX.

```sh
research-run -- go run ./cmd/asts-fast-review -observation -market equity -board TQBR -symbol MGNT -pcap "$D/dump-eq_09_49-10_05.pcap.gz" > MGNT.json
research-run -- go run ./cmd/asts-fast-review -observation -market currency -board CETS -symbol GLDRUB_TOM -pcap "$D/dump-cur_09_45-10_15.cap.gz" > GLDRUB_TOM.json
```

Сверены RptSeq 101523 и 36016. Время UTC и параметры инструмента относятся
к началу последнего полного снимка W. До пяти цен на сторону, количество
суммируется по открытым заявкам, десятичные значения передаются строками.
Обновления после снимка не входят в книгу. Пропуски общего канала OLR
учитываются отдельно от сверки символа. При `-strict-lines` непарная запись
не порождает документ. Архив не подтверждает текущую торговую фазу или счёт.

## 12 декабря 2026 — справочник, статусы и поиск разрывов ASTS

Для воспроизведения укажите каталог двух публичных архивов из раздела ниже в `D`. Параметры относятся к [шаблонам октября 2025 года](https://ftp.moex.com/pub/FAST/ASTS/template/FIX50SP2-2025-Oct.xml) и [Production2](https://ftp.moex.com/pub/FAST/ASTS/config/config_production2.xml).

```sh
research-run -- go run ./cmd/asts-fast-review -market equity -board TQBR -symbol MGNT -pcap "$D/dump-eq_09_49-10_05.pcap.gz" -reference -audit-reports
research-run -- go run ./cmd/asts-fast-review -market currency -board CETS -symbol GLDRUB_TOM -pcap "$D/dump-cur_09_45-10_15.cap.gz" -reference -audit-reports
research-run -- go run ./cmd/asts-fast-review -market equity -board TQBR -symbol SBER -pcap "$D/dump-eq_09_49-10_05.pcap.gz" -recover
```

Первые две команды проверяют книгу, справочник IDF и статусы ISF. Третья должна вернуть код 1 из-за пропуска RptSeq 140712 после последнего снимка 138848. Запись обрывается до следующего полного снимка SBER. В остальном потоке акций среди 4093 пар режима и символа других внутренних разрывов RptSeq не найдено. Интервал между пакетами 4447762 и 4447832 содержит пропуск 4447829. Содержимое этого пакета неизвестно. В валютном архиве у 18 пар наблюдаемых разрывов нет. `-audit-reports` показывает сводку и до 16 примеров без попытки восстановить другие книги. Для выбранного инструмента незакрытый пропуск между полученными отчётами после последней сверки всегда приводит к ошибке.

`-reference` включает дополнительные группы IDF/ISF. Порты A для акций 18049/18050, для валюты 18009/18010. У B порт увеличен на 1000, последний октет группы на 128. Для публикации определения нужен полный цикл 2915 с номера 1 до заявленного количества сообщений 911 и единственным совпадением символа и режима. Обрыв IDF или ISF прерывает проверку. При `-strict-lines` наличие парных сообщений проверяется также на этих двух потоках. Размер лота и делитель показываются отдельно. Проверка шага выполняется по ценам покупок и продаж из снимков и обновлений после получения полного цикла. Удаления исключены. Это отдельная проверка от сверки RptSeq, одна и та же заявка может встретиться в нескольких снимках.

| Режим и код | Циклы | Лот / делитель | Валюта / расчёты | Шаг | Проверено цен | До первого цикла |
|---|---:|---|---|---:|---:|---:|
| TQBR/MGNT | 4 | 1 / 1 | RUB / RUB | 0,5 | 24 191 | 13 744 |
| CETS/GLDRUB_TOM | 90 | 1 / 1 | GLD / RUB | 0,1 | 39 646 | 0 |

`Latest` относится к последнему полному циклу IDF. `Events` содержит полученные изменения статуса инструмента (2106, поле 326) и события рынка (2107, поле 340). Время 52 сохранено строкой UTC. `SnapshotStatuses` учитывает поле 1682 только полных снимков. Все пять снимков MGNT имеют статус 17. В ISF между ними есть переход в 18 и возврат в 17. У GLDRUB_TOM наблюдались 119, 18 и 17. Период отдельной заявки не определяет текущую фазу рынка. См. [описание статусов MOEX](https://ftp.moex.com/pub/FAST/ASTS/docs/ENG_Market_Data_Multicast_User_Guide_Ver_5_1.pdf#page=50). Исторический отчёт не устанавливает актуальность данных, полномочия участника или готовность к торговле.

В `internal/astsfast/testdata` файлы cur-N.udp и eq-N.udp получены из кадра N соответствующего публичного архива, начиная с 1. В первых 100 тысячах кадров валютного файла удаление 1344 и 30932 по отдельности проверяет отказ на потерях IDF №80 и ISF №18184.

## 12 декабря 2026 — линии ASTS FAST и восстановление

`asts-fast-review` принимает один общий PCAP с адресами [Production2](https://ftp.moex.com/pub/FAST/ASTS/config/config_production2.xml). Для OLR/OLS это 239.195.1.41–42 на 18041–18042 и .169–170 на 19041–19042 у акций, .1–2 на 18001–18002 и .129–130 на 19001–19002 у валюты. Сравнение двух копий по номерам и восстановление по снимкам описаны в [руководстве, §3.4](https://ftp.moex.com/pub/FAST/ASTS/docs/ENG_Market_Data_Multicast_User_Guide_Ver_5_1.pdf#page=34). В записи время 52 возрастает внутри каждого потока. Для перестановки используется окно 256 уникальных пакетов по времени 52. Поздний пакет за границей окна или противоречивые копии завершают проверку ошибкой. У OLS номера начинаются заново с 1 в каждом цикле. В счётчики входят heartbeat.

По умолчанию результат относится к инструменту. `Lines` отдельно показывает потери внутри наблюдаемого диапазона потока и покрытие A/B. В обоих публичных файлах есть только A. В OLR акций пропущен №4447829 при непрерывных проверенных RptSeq MGNT. Содержимое потерянного пакета неизвестно. В OLR валюты разрыва нет. `-strict-lines` требует хотя бы одну пару одинаковых пакетов в каждом из OLR и OLS и отсутствие наблюдаемых пропусков в объединённых потоках. При провале строгого условия после успешной сверки книги CLI выводит JSON и возвращает код 1.

Обычный режим останавливается на пропуске RptSeq. Флаг `-recover` разрешает начать заново с полного снимка, если для каждого разрыва RptSeq обнаружен пропуск UDP между соседними пакетами инструмента. Пропущенный интервал целиком исключается из Applied и указан в SkippedReports. Нужен следующий полный снимок с изменениями и точным совпадением заявок. Это не восстанавливает историю потерянных событий и не даёт разрешения на отправку приказа.

```sh
research-run -- go test -race -v -count=1 ./cmd/asts-fast-review -run '^TestPublishedPair$' -args -asts-currency-pcap /путь/dump-cur_09_45-10_15.cap.gz
```

Тест создаёт модельную B из первых 100 тысяч кадров. Только на A удаляется обновление №17393 или промежуточный фрагмент снимка №88. В обоих случаях 534 отчёта сверены по 20 изменённым снимкам. При двойной потере обновления новая база на RptSeq 358 подтверждена ещё 176 обновлениями до 534, в книге 403 заявки. Расхождение MDEntryID двух копий обнаружено до применения. Пара независимых физических линий остаётся внешним испытанием.

## 12 декабря 2026 — архивная проверка ASTS FAST

`cmd/asts-fast-review` читает UDP из локальной записи. Для повторения из корня SDK с распакованным каталогом загрузок в текущей директории (сами файлы остаются сжатыми) выполнить

```sh
research-run -- go run ./cmd/asts-fast-review -market equity -board TQBR -symbol MGNT -pcap dump-eq_09_49-10_05.pcap.gz
research-run -- go run ./cmd/asts-fast-review -market currency -board CETS -symbol GLDRUB_TOM -pcap dump-cur_09_45-10_15.cap.gz
```

[Записи](https://ftp.moex.com/pub/FAST/ASTS/dump/) и [описание источника](https://ftp.moex.com/pub/FAST/ASTS/dump/readme.txt). SHA-256 фондового архива `196a5d6c4ab81fd8e3958ec4e3e9835cc5d3b7f3d5c115a8f091853855f6d9a0`, валютного `7e31d6a11321ac534f3ccc71c2014d809bc7dd41d24bbced07dfba9df0c82894`. В `internal/astsfast/testdata` находятся только полезные нагрузки UDP кадров 31 и 94 первого архива, 30956 и 33815 второго (нумерация с единицы).

Порты 18041/18042 и 18001/18002, шаблоны 2920/2910 и 3710/3700 [FIX50SP2-2025-Oct](https://ftp.moex.com/pub/FAST/ASTS/template/FIX50SP2-2025-Oct.xml), SHA-256 `ff691f11f688cd604a2a861f0ecfe4080a4a6c313de7287048c276d745ccf603`. Словарь copy локален для пакета. [Сборка снимка](https://ftp.moex.com/pub/FAST/ASTS/docs/ENG_Market_Data_Multicast_User_Guide_Ver_5_1.pdf#page=36) требует непрерывных фрагментов от RouteFirst до LastFragment. Между полными снимками сверяются RptSeq, границы MsgSeqNum по полю 369, набор ID, стороны, цены, количества, статусы и подфазы заявок. Пустая книга обозначена J. Пропущенный фрагмент исключает снимок из сравнения. Пропуск обновления, противоречие, смена сессии со сбросом номера или отсутствие интервала с изменениями завершают проверку ошибкой. Лимит 250 тысяч заявок и столько же ещё не сверенных обновлений на инструмент.

На MGNT получено 5 снимков, 4 интервала с изменениями, RptSeq 64517–101523, 37006 обновлений и 2796 заявок в конце. На GLDRUB_TOM получено 60 снимков, 50 интервалов с изменениями, RptSeq 0–36016, 36016 обновлений и 444 заявки. Хвост после последней границы (8707 и 1107 записей) в сверку не входит. Прочие шаблоны учитываются отдельно. Проверка охватывает журнал заявок одного инструмента. Допуск к торгам, фаза рынка, справочник, целостность остальных потоков и сетевое восстановление A/B по этому результату не определяются.

## 12 декабря 2026 — количественная сверка позиции по двум снимкам и каналам MFIX

Код клиента обязателен в обоих снимках и в отчётах Trade и Drop Copy для выбранных счёта, фирмы, инструмента и режима. Идентификаторы области сверки с пробелами по краям отклоняются без обрезки. Это исключает ложное совпадение остатков, когда события пропущены из-за повреждённого кода клиента. В отдельной команде `review-order-fills` роль клиента может отсутствовать, но переданный код проверяется.

Команда `asts-session-check review-position -before before.json -after after.json -trade trade.fix -drop-copy copy.fix` работает локально. Оба снимка имеют одинаковую форму. Это входной формат сверки, который заполняется данными независимого источника и подтверждёнными границами записей.

```json
{
  "market":"equity", "trade_recipient":"TRADE", "copy_recipient":"COPY",
  "firm":"FIRM", "account":"ACCOUNT", "client":"CLIENT",
  "board":"TQBR", "symbol":"SBER", "date":"20261210", "settlement":"20261211",
  "unit":"SBER", "quote":"RUB", "lot":"10",
  "as_of":"2026-12-10T10:59:00Z", "trade_seq":4, "copy_seq":81,
  "units":"100", "gross_cash":"2000",
  "open_orders":{"55":{"side":"1","ref":"R55","total":"4","cum":"1","limit":"11"}}
}
```

Снимок задаёт одну дату, клиента, торговый счёт, режим, инструмент и дату расчётов. Для валютного спота `unit` и `quote` задают базовую и котируемую валюты в начале кода пары. Объём заявки и исполнение задаются в лотах, позиция в штуках или базовой валюте. Деньги относятся к валовым расчётам по выбранному инструменту до комиссий. Режим рассчитан на обычные лимитные заявки с ценой за единицу, без перевода средств и иных изменений баланса в интервале.

Обе непрерывные записи начинаются после соответствующего номера первого снимка и доходят включительно до номера второго. В каждом потоке нужен хотя бы один кадр. Время отправки и время целевых событий должны лежать в интервале (начало, конец]. Учитываются новые заявки, частичные и полные исполнения, снятия и смежные точные повторы. Порядок разных заявок между записями может отличаться. Для сделки нужны 64 и 6029. Открытые остатки сверяются по номеру, стороне, клиентской ссылке, лимитной цене, объёму и накопленному исполнению. Код 0 и `matched_position` означают совпадение проверенных событий, открытых заявок, позиции и валовых денег с конечным снимком. Охват предоставленных данных и соответствие фактическому счёту проверяются у участника отдельно. Воспроизведение — `go test -race -count=1 -run TestPositionReview ./cmd/asts-session-check`.

Для изменения до первого исполнения в `review-position` нужны отчёты обоих потоков `35=8,150=5` с новой активной заявкой, предыдущим номером в 9945 и новым в 37. В Trade сверяется прежний ClOrdID по 41. При 11=N/A в копии ссылка восстанавливается по парному событию. Замена не меняет позицию. Исполнения проверяются уже по новому лимиту, номеру и количеству. Старый номер закрыт для следующих событий. Отсутствие связи номеров означает нехватку доказательств.

Отдельно считается отказ изменения в Trade с `35=9,434=2,39=8` для известной открытой заявки без поля 84. Сам отказ не снимает остаток. При частичном исполнении биржа отклоняет замену (код 900 в тексте). Случаи с CancelOrigOnReject=Y и указанным CxlQty требуют отдельной проверки. Сверка не классифицирует причину отказа по тексту и не удостоверяет исходящую команду без журнала отправителя. Проверка двух рынков — `go test -race -count=1 -run 'TestPositionReview/.*/replacement' ./cmd/asts-session-check`. [MFIX Trade](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/mfix_trade_services) · [MFIX Drop Copy](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/mfix_drop_copy)

## 12 декабря 2026 — сверка исполнений одной заявки с Drop Copy

Команда `review-order-fills` читает две независимые входящие записи ASTS Developers в двоичном формате FIX с разделителем SOH. Укажите рынок, биржевой номер обычной заявки с постоянным количеством и календарную дату её исполнений. Для фондового рынка выберите `equity`, для валютного спота — `currency`.

```sh
./asts-session-check review-order-fills -market equity -order "$exchange_order" -date "$yyyymmdd" \
  -trade transaction-in.fix -drop-copy independent-copy-in.fix
```

Берите непрерывные фрагменты каждой сессии, включающие первое и последнее исполнение заявки и, при частичной отмене, оба подтверждения снятия. Начальные номера и пользователи двух каналов могут различаться. В пределах файла проверяются отправитель, постоянный получатель, контрольная сумма и непрерывность номеров. Допустим смежный повтор предыдущего кадра с подтверждённым временем оригинала и тем же содержимым. Разрыв, GapFill, смена сессии или непроверенный повтор требуют предварительной сверки исходной записи. Команда принимает Execution Report, Heartbeat и TestRequest, пропускает отчёты по другим биржевым заявкам. Интервал должен укладываться в выбранный календарный день для событий этой заявки.

Для `35=8,150=F` сравниваются фирма, клиент при наличии, счёт, режим торгов, инструмент, сторона, количество заявки, цена, количество сделки, CumQty, остаток, статус и время исполнения с учётом поля 9412. Сравнение десятичных величин точное. При наличии сверяются валюта и дата расчётов. Для подтверждения дня требуется поле 75 или 9173. Внутри потока проверяется формат ExecID по ASTS 2026-3. В торговой сессии проверяется уникальность номера сделки в выбранной заявке. В копии два исполнения одной заявки за секунду могут получить одинаковый ExecID. Последовательные значения CumQty и LastQty позволяют сверить оба исполнения по отдельности. Изменения количества, связанные сделки, РЕПО, свопы и предварительные сделки требуют отдельного разбора. [MFIX Trade](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/mfix_trade_services) · [MFIX Drop Copy](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/mfix_drop_copy) · [Группа Parties](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/field_groups)

Код 0 означает, что записи согласованы до полного исполнения (`matched_filled_order`) либо до отмены остатка после частичного исполнения (`matched_partial_cancel`). В последнем случае оба канала подтвердили снятие и тот же исполненный объём. Счётчик `matched_fills` включает только попарно подтверждённые исполнения. Совпадающий незакрытый префикс даёт `matching_partial_order`, отсутствующий в копии отчёт — `missing_drop_copy_fill`, оба с кодом 1. Если во второй записи отчёт появился позже, повторите сравнение с дополненным файлом. Для вывода о позиции по счёту нужны начальная позиция, полнота видимости и остальные операции этого счёта.

## 12 декабря 2026 — выбор рынка для административного сеанса MFIX

Административная проверка принимает `SendingTime` (52) и `OrigSendingTime` (122) в формате `YYYYMMDD-HH:MM:SS` с необязательной дробью из 3, 6 или 9 цифр после точки. При неверном времени возвращается `invalid_frame`, сохранённые номера не продвигаются, требуется сверка последовательности. Для восстановления пропусков сохраняется требование наносекундной точности. У времени исполнения (60) допустимы целые секунды или дробь из 1–9 цифр. Во всех случаях час состоит из двух цифр.

Параметр `-market equity|currency` выбирает транзакционную сессию ASTS Developers / Internet. По умолчанию действует `equity`. Каждый профиль использует свой адрес, CompID контрагента и область курсора.

| Рынок | Адрес | TargetCompID | Область курсора |
|---|---|---|---|
| `equity` | `91.208.232.200:9120` | `MFIXTradeID` | `asts-eq-t1/MFIXTradeID` |
| `currency` | `91.208.232.200:9212` | `MFIXTradeIDCurr` | `asts-fx-developers/MFIXTradeIDCurr` |

Используйте файл реквизитов и отдельный приватный каталог выбранной сессии. Для инициализации валютного курсора укажите согласованные с участником номера. Команда инициализации работает локально.

```sh
./asts-session-check -market currency -init -credentials "$fx_login_file" \
  -state-dir "$fx_session_dir" -next-in "$confirmed_in" -next-out "$confirmed_out"
```

При повторном запуске клиента с другим рынком тот же каталог отклоняется до соединения. Существующий фондовый курсор читается в прежнем формате. В JSON результата поле `market` отражает выбранный профиль. Оба профиля проверены на локальном TCP-сервере, включая ResendRequest и сверку отчётов. Для приёмки валютной сессии у участника остаются проверка прав, согласование номеров и фактический обмен со стендом. [Таблица тестовых сред MOEX, с. 1–2](https://ftp.moex.com/pub/FAST/ASTS/docs/ASTS_TestEnvironments-7.pdf#page=2)

## 12 декабря 2026 — пропуск входящих номеров в сеансе фондового MFIX

После подтверждённого Logon административный клиент автоматически запрашивает один конечный диапазон до 2000 пропущенных номеров. Кадр, по которому обнаружен разрыв, ждёт окончания сверки. Клиент читает повторы и GapFill из того же соединения. Для положительной сверки передайте `-resend-originals <файл>` с независимой записью оригиналов ровно этого диапазона, той же сессии и торговой даты (формат описан ниже). Времена оригиналов должны лежать между SendingTime двух соседних с разрывом кадров контрагента. Один запуск обслуживает один разрыв. Встречный сброс нумерации и новый разрыв во время повтора требуют отдельной сверки.

В JSON поле `resend` содержит границы запроса и результат. Поле `transport_complete` означает, что ответ закрыл все номера. Поле `application_complete` означает, что все требуемые прикладные кадры этого диапазона сверены с оригиналами. Если GapFill перескочил отчёт, клиент сообщает `application_data_skipped`; при закрытом диапазоне без архива — `original_archive_required`. В обоих случаях отложенный кадр остаётся необработанным и повторный вход блокируется сохранённым курсором до сверки. Если в архиве есть Reject, Logout, Logon или SequenceReset, обмен останавливается даже при полной доставке прикладных данных. Точный дубль последнего отчёта до следующего штатного кадра учитывается только в счётчике дублей. Число `skipped_execution_reports` интерпретируется только при наличии независимого архива.

Локальный TCP-сценарий с номерами 5 → 9 воспроизводится командой `GOWORK=off GOPROXY=off go test -race -count=1 -run TestSessionResend -v ./cmd/asts-session-check`. Используются синтетические реквизиты и временный каталог курсоров.

## 11 декабря 2026 — сверка записанного ответа MFIX на ResendRequest

`asts-session-check review-resend` читает три бинарных файла с разделителем SOH. Нужны один исходящий запрос с конечным диапазоном до 2000 номеров, независимая непрерывная запись исходных входящих кадров этого диапазона и входящий ответ с повторами или GapFill. При сборе сохраните принадлежность всех трёх файлов одному сеансу. CompID и номера могут повторяться в другие дни. Для сравнения времён нужны согласованные часы.

```sh
./asts-session-check review-resend -peer MFIXTradeID \
  -request request.fix -originals originals.fix -reply reply.fix
```

Команда работает без сети и доступа к курсору. Для валютного developers-стенда укажите `-peer MFIXTradeIDCurr`. Сверяются направления сообщений, номера, BodyLength, CheckSum, время оригинала и байты упорядоченных полей за исключением длины, контрольной суммы и меняющихся полей повтора (43, 52, 122). Порядок и значения полей повторяющихся групп участвуют в сравнении. Поддержаны записи с наносекундным временем по спецификации ASTS 2026-3. Административный клиент формирует исходящий SendingTime (52) в том же формате UTC. [Тестовые среды MOEX, с. 2](https://ftp.moex.ru/pub/FAST/ASTS/docs/ASTS_TestEnvironments-7.pdf#page=2) · [Нумерация](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/session_scripts) · [Заголовок ASTS](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/field_groups)

На модельных записях обеих площадок точный повтор отчёта с тем же номером посчитан один раз. Если GapFill закрывает номер оригинального отчёта, `transport_complete=true`, `application_complete=false`, код выхода 1. При неполном диапазоне оба признака ложны. Код 0 доказывает совпадение прикладных кадров внутри указанного диапазона. Число отчётов отражает отдельное поле `recovered_execution_reports`. Для позиции и исполнения в торговом профиле по-прежнему требуется сверка по прикладным идентификаторам с независимым источником. Открытый диапазон (16=0) и пересечение сброса номеров требуют отдельной записи с определёнными границами. [Записи для воспроизведения](/home/agent/artefacts/sleipnir/reports/2026-12-11-moex-replay-load/result.md)

## 11 декабря 2026 — нумерация диагностического клиента фондового MFIX Т1

В `cmd/asts-session-check` перенесён административный сеанс ранее применённого фондового клиента. Команда использует фиксированный тестовый маршрут INET/MFIXTradeID. Режим инициализации требует закреплённых участником входящего и исходящего номеров. Создание курсоров не открывает сетевое соединение.

```sh
go build -o asts-session-check ./cmd/asts-session-check
./asts-session-check -init -credentials "$test_login_file" -state-dir "$session_dir" \
  -next-in "$confirmed_in" -next-out "$confirmed_out"
```

Каталог должен быть выделен одному экземпляру сессии, принадлежать запускающему пользователю и иметь права 0700. Для существующего клиента перенесите подтверждённые номера и исключите прежнего отправителя до первого подключения новой командой. При уже согласованной проверке на Т1 укажите те же `-credentials` и `-state-dir` без флагов инициализации. При старте команда ставит постоянную отметку до отправки Logon. Только подтверждённый обмен Logon, TestRequest/Heartbeat и Logout позволяет сохранить следующую пару номеров и снять отметку. При обрыве, смене московской календарной даты, несовпадении номеров или Reset повтор требует сверки с контрагентом. Дата ограничивает повторное использование сохранённых номеров. Она не устанавливает момент смены торгового дня. Для нового дня используйте отдельно подтверждённые номера и новый приватный каталог, сохранив предыдущий для сверки. В ответе Logon проверяются 98=0, согласованный 108=10 и значение 1409=0 при наличии статуса. Для этой проверки без смены пароля статус необязателен по русской спецификации ASTS 2026-3. [Поля сообщений](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/session_messages) · [Нумерация и сброс](https://docshub.moex.com/docs/protocols/equity-fx-money/fix/specification/session_scripts).

Отчёт содержит численные курсоры, подтверждённые стадии и общий код результата. Поддержка запроса пропуска описана в записи от 12 декабря.

`go test -race -count=1 ./cmd/asts-session-check` проверяет штатный и отклонённый вход, две последовательные сессии разных процессов, обрыв третьего входа, эксклюзивность каталога и обнаружение повреждённого курсора. Проверка этой версии выполнена на локальном FIX-сервере. Валютный профиль описан в записи от 12 декабря.

## 10 декабря 2026 — один пропуск ORDERS-LOG через Historical Replay

Команда `simba-replay fetch` использует два адреса Historical Replay группы ORDERS-LOG
из конфигурации Т1. При доступе через SSH для каждого биржевого адреса нужен свой
локальный проброс. В `frames.raw` обе линии должны подтверждать одни и те же
пакеты непосредственно перед и после пропущенного номера. В запросе протокола
есть только номер, поэтому ответ проверяется по сессии из инкрементального заголовка,
биржевому времени соседей и типам сообщений SBE v10.

```sh
go run ./cmd/simba-replay fetch -seq 285607 -frames "$archive/frames.raw" \
  -primary "127.0.0.1:$primary_port" -secondary "127.0.0.1:$secondary_port" \
  -out "$new_replay_dir"
```

Команда выполняет по одному запросу к каждому адресу. При совпадении байтов
появляется новый каталог для `moex-preflight -replay-dir` с файлами
`primary.packet`, `secondary.packet`, `verified-at`. Время `verified-at`
отражает фактическую проверку серверных ответов. Готовность книги по архиву
и применимость восстановленного пакета устанавливает `moex-preflight`.

## 7 декабря 2026 — приватное восстановление SPECTRA

Ядро может читать сохранённую реплику через `plaza.Replay` и сопоставлять команды с сетевыми подтверждениями TWIME по числовым идентификаторам инструмента, сессии и заявки. Локальный шлюз `forts/twimetest` воспроизводит потерю первого подтверждения. Условия полноты реплики и ограничения Т1 приведены в [описании приватного среза](plaza-private.md).

## 1. Project scope and staging

- **v1.0 (current)** — FORTS (Derivatives market: futures + options,
  `engine=futures&market=forts` on ISS) MVP: reference data + historical
  candles (ISS), order entry (FIX Gate), market data (SIMBA SPECTRA).
- **v2.0** — Shares (equities, T+ mode) as an independent `shares/`
  package on the same internal transport layer (internal/iss,
  internal/fix, internal/simba, orderbook) — never by reusing `forts/*`
  code (see architecture principle below).
- **v2.5** — full exchange coverage (FX market, Money market, remaining
  ISS-only instruments).

## 2. Architecture principles (do not violate)

1. **Two layers, no cross-section reuse.** `internal/*` (iss, fix, simba)
   and `orderbook` are protocol/transport primitives with zero knowledge
   of "futures" vs "shares". Section packages (`forts/`, future `shares/`)
   own their own domain types, wire mapping, and business logic. A future
   `shares/` package must NOT import or call into `forts/*` — if two
   sections need the same behavior, the shared code belongs in an
   `internal/*` package, not in one section reused by the other.
2. **Naming mirrors the exchange, not a generic template.** ISS calls the
   derivatives section "FORTS" — so does this SDK (`forts/`), not
   `futures/` or `swap/`. The planned equities package will be `shares/`
   (ISS: `engine=stock`), not `spot/`.
3. **No import cycle between root and sections.** `moex.Client` cannot
   import `forts` (would need Config/Client types from root first). Every
   section registers a lazy factory via `moex.RegisterFortsFactory` in its
   own `init()` — identical to `okx.RegisterSwapFactory` in go-okx. Caller
   idiom: `client.Forts().(*forts.Client)`.
3. **Allocation-conscious on hot paths.** No generic/reflection-based
   codecs on the SIMBA/FIX read paths (reflection is used exactly once,
   in `internal/iss/table.go`, where ISS is inherently low-frequency).
   Hand-written FIX tag=value codec and SBE decoders instead of
   `quickfixgo` — see `internal/fix/message.go` and
   `internal/simba/packet.go` doc comments for the rationale. The SIMBA
   hot-path API is `simba.ParsePacket` + `Packet.Next` + value-type
   accessors (`Message.OrderUpdate()`, `Snapshot().Entry(i)`, ...):
   zero heap allocations per packet, enforced by
   `TestParsePacketZeroAlloc`. `DecodePacket`/`Decoded` (pointer fields,
   first message only) are compatibility wrappers — do not use them in
   new code.
4. **Wire truth comes from pcap, not from the spec.** Every change to
   `internal/simba`, `orderbook` or `forts/stream.go` must keep
   `go test ./cmd/simba-replay/` green (reference model vs. production
   fixtures) and should be re-run with `simba-replay verify` on the full
   MOEX captures. See `docs/rework-plan-2026-09-02.md` (plan and defect
   list) and `docs/pcap-findings-2026-09-02.md` (what the wire actually
   does: multi-message packets, RptSeq semantics, snapshot cycles,
   schema version 8 in production).

## 3. MOEX connectivity model (why there's no single REST+WS client)

Unlike Binance/OKX/Bybit, MOEX has no unified "API key + REST/WS" surface.
Three independent transports, each solving one concern:

| Concern | Transport | Package | Notes |
|---|---|---|---|
| Reference data, candles, history | **ISS** (HTTP/REST, JSON) | `internal/iss` | Public. Free tier: ~15 min delayed, ~10 req/s. Paid tier: passport-cookie auth (`internal/iss/auth.go`), higher limits — exact ceiling unconfirmed, see §5. |
| Order entry (New/Cancel/Replace/MassCancel) | **FIX Gate** (FIX 4.4, TCP) | `internal/fix` | Requires SenderCompID issued by MOEX/broker (see §5). No Market OrdType — see `forts/types/enums.go`. |
| Market data / order book (FORTS) | **SIMBA SPECTRA** (SBE over UDP multicast) | `internal/simba` | **Requires exchange colocation** or a broker low-latency circuit. Outside that environment, `simba.Listen` joins the socket successfully but receives nothing — this is expected, not a bug. |

Not implemented (out of v1.0 scope, listed for completeness):
**TWIME** (binary FORTS order entry, faster than FIX Gate — a v1.x upgrade
path once FIX-based trading is proven out), **Plaza II** (legacy universal
FORTS gateway), **ASTS Bridge** / equities FIX Gate (v2.0, Shares).

## 4. What v1.0 actually implements (status: code-complete, unit-tested)

- `internal/moexlog`, `internal/moexmet`, `internal/moexerr` — shared
  logging/metrics/error plumbing (mirrors go-okx's `okxlog`/`okxmet`/`okxerr`).
- Root `moex` package — `Config`/`DefaultConfig`/`Client`/`Logger`/`Error`
  public surface.
- `internal/iss` — generic columnar-JSON table parser + REST client,
  token-bucket limiter, passport cookie auth.
- `internal/fix` — FIX 4.4 tag=value codec, TCP framing, session layer
  (Logon/Heartbeat/MsgSeqNum/ResendRequest, jittered reconnect backoff).
- `internal/simba` — allocation-free packet iterator (`ParsePacket`,
  `Packet.Next`, `Message.*` accessors) over every SBE message of a
  datagram, schema-version-aware template mapping (`Kind`; versions 8 and
  9), strict header guards (MsgSize, SchemaID, Version); a **partial**
  SecurityDefinition decode (Symbol/SecurityID prefix only — see §6), UDP
  multicast listener. `Walk`/`DecodePacket` are tolerant wrappers for the
  harness and v1.0 callers.
- `internal/pcap` + `cmd/simba-replay` — offline harness over MOEX's
  public production captures (flows/stats/verify/extract) and golden
  fixtures in `internal/simba/testdata/`.
- `orderbook` — protocol-agnostic L3 engine (per-order state + L2
  aggregation, sequence-gap detection), reusable by `shares/` in v2.0.
- `forts/` — `Client` (lifecycle/Connect/Close), `TradingClient` (order
  entry via FIX, ClOrdID correlation, open-order cache, WatchOpenOrders),
  `AccountClient` (fill-derived position tracking + SeedPosition),
  `MarketDataClient` (ISS reference data/candles, SIMBA order book via
  ResolveSecurityID/WatchOrderBook).
- `examples/market-data`, `examples/trading`, `examples/orderbook` —
  runnable demonstrations of each transport tier (market-data needs no
  credentials at all; trading needs FIX Gate credentials; orderbook needs
  colocation).
- Every internal package plus `forts/` has unit tests (`go test ./...`
  passes clean under `-race`); FIX/SIMBA tests use synthetic wire bytes,
  no live connection needed.

## 5. Open questions — need input from the exchange/broker/user

These block moving from "compiles and unit-tests pass" to "trades on the
real FORTS test circuit." Tracked here so they don't get silently
forgotten between sessions.

1. **Test circuit credentials** (FIX Gate SenderCompID, host/port for the
   test environment; ISS paid-tier login). Public documentation does not
   expose test-circuit connectivity details — these must come from
   MOEX/broker directly. User: will request; agent should keep developing
   against publicly available info (live production ISS, public FIX Gate
   spec, public SIMBA schema) in the meantime — this is exactly what v1.0
   did.
2. **Colocation ETA** (required for any real SIMBA traffic). User: ETA to
   be confirmed; **decision made: SIMBA ships in v1.0 regardless** (code
   is written and unit-tested against the schema now; it simply won't
   receive UDP data until colocation/broker circuit is live — same
   "compiles, doesn't have a live socket yet" state as the FIX trading
   path before test credentials arrive).
3. **Instrument access.** Some FORTS instruments are restricted to
   qualified investors; the account used for live trading must have that
   status with the broker providing connectivity before go-live (not
   before development).
4. **Currency hedging.** If the target contracts are RUB-margined, a
   USD/RUB hedge (Si futures) is a trading-strategy concern for the
   consuming application, not an SDK concern — `go-moex` only needs to
   support trading Si alongside other contracts, which it already does
   (no instrument-type restriction in `forts.TradingClient`).
5. **SIMBA A/B redundancy — DONE (stage 3, 2026-09-02).** `forts.BookSession`
   joins both legs when `IncrementalGroupB`/`SnapshotGroupB` are set and
   merges them by `MsgSeqNum` in `forts/feed.go` (duplicates dropped,
   out-of-order packets held until the missing one arrives from either
   leg). Joins are source-specific (`SIMBAConfig.SourceIPA/B`, Linux
   `IP_ADD_SOURCE_MEMBERSHIP`, what MOEX's reference client does; any-source
   fallback elsewhere). Verified offline with simulated 1–5 % loss per leg on
   production captures (`simba-replay session -ab -loss ...`): zero book
   mismatches.
6. **SIMBA TCP Replay service — DONE (stage 3).** `internal/simba/replay.go`
   implements §4.2.6 (Logon/MarketDataRequest/Logout over the Snapshot packet
   framing, ≤1000 packets per request, 1 s activity timeout). The feed layer
   requests a replay when a gap stays open for `FeedConfig.GapTimeout` (20 ms)
   and falls back to the Snapshot feed if it fails or the gap is too large.
   Untested against the real endpoint (no circuit yet) — only against the
   protocol fake in `replay_test.go` and the capture-backed replayer of the
   harness.
7. **SIMBA socket buffer sizing.** `SIMBAConfig`/`ListenerConfig` expose
   `SocketReadBufferBytes` (SO_RCVBUF) but there is no MOEX-recommended
   value yet — needs to come from the colocation provisioning docs or MOEX
   support once that environment exists. Production averages 3 500
   packets/s on the Incremental feed with bursts at the open; start at
   8–16 MB.
8. **`EmptyBook` scoping — RESOLVED by captures.** `EmptyBook(4)` is a global
   "clear every book" (daily reset / clearing, spec §4.2.8); no
   per-instrument variant was observed in production traffic
   (docs/pcap-findings-2026-09-02.md). After it the Incremental feed alone
   defines the books (re-broadcast with `PossDupFlag`, `RptSeq=0`), which is
   what `BookSession` implements.
9. **`TimeInForceFOK` (tag 59 = "4").** Follows the FIX 4.4 standard
   enumeration; not explicitly confirmed against MOEX FORTS FIX Gate spec
   text at authoring time. Confirm against the test circuit once available.
10. **FIX OrdRejReason/CxlRejReason → ErrorKind mapping**
    (`internal/moexerr/errors.go`) is a best-effort mapping from the FIX
    4.4 standard enumeration; needs contract-test verification against
    real FIX Gate rejects once test-circuit access exists (crypto-index
    futures and Si specifically, since those are the target instruments).
11. **`SecurityDefinition` is only partially decoded** (Symbol + SecurityID
    prefix of the root block — see `internal/simba/types.go` doc). Margins,
    price limits, CFICode, event dates etc. are not decoded because v1.0
    sources all of that from ISS instead. Revisit if a use case needs a
    field only SIMBA carries (e.g. real-time trading-status changes
    intraday, which ISS reference data does not push).
12. **ISS candles pagination.** `GetHistoricalCandles` issues exactly one
    ISS request per call. Empirically (see §7), ISS silently ignores a
    `limit` parameter larger than its internal page size and returns
    however much history it has buffered for that interval rather than
    the exact requested count — proper pagination (loop on the `history.cursor`
    equivalent / iss.meta paging block) is a v1.x follow-up, not done here.

## 6. Known limitations (intentional trade-offs, not bugs)

- **Position tracking accuracy** (`forts/types/position-info.go`,
  `forts/account.go`): FORTS FIX Gate has no "Position Report" message.
  Positions are derived purely from Execution Reports (`ExecType=Trade`)
  observed during the current process's lifetime. Accurate for fills
  since the SDK started tracking; **wrong (starts at zero) for pre-existing
  positions** until reconciled via `AccountClient.SeedPosition` at
  startup. This is a hard external-data-source limitation, not something
  more code can fix without a Plaza II clearing feed or broker EOD report
  integration (out of scope for v1.0).
- **`orderbook.Engine` keeps price levels in two sorted slices** (stage 4):
  top of book is O(1), `TopN(side, n, dst)` copies into the caller's buffer
  without allocating, a new/emptied level costs a memmove of the side's
  levels (hundreds of entries on FORTS). `Levels(n)` allocates a fresh
  slice — convenience for non-hot callers.
- **`Engine` is not internally synchronized** — callers must serialize
  `ApplyDelta`/`LoadSnapshot`/`Clear` calls per instrument.
  `forts.BookSession` holds one mutex over all its books and invokes
  `OnBook` under it; read engines only from that callback (or under your
  own synchronisation with it).
- **One SIMBA multicast interface (`NetworkInterface`) shared by every
  `Listen` call** — fine for a single-NIC colocation host; a multi-circuit
  redundant setup would need per-group interface selection, not modeled
  in v1.0's `SIMBAConfig`.

## 7. Verified against live ISS (production, no credentials)

Confirms the SDK's column mapping and the SECID/SHORTNAME naming
inversion documented in `forts/market.go` against real data (checked
2026-07-28):

```bash
curl 'https://iss.moex.com/iss/engines/futures/markets/forts/securities.json?iss.meta=off&iss.only=securities&securities.columns=SECID,SHORTNAME,DECIMALS,MINSTEP,LOTVOLUME,STEPPRICE,LASTTRADEDATE,ASSETCODE&limit=5'
# columns: ["SECID","SHORTNAME","DECIMALS","MINSTEP","LOTVOLUME","STEPPRICE","LASTTRADEDATE","ASSETCODE"]
# row: ["SiZ6","Si-12.26",0,1.00000,1000,1.00000,"2026-12-17","Si"]
#        ^short (wire "Symbol")  ^^^^^^^^ long (used as FIX Symbol/tag 55 per spec §3.2.5 note 5)
```

```bash
curl 'https://iss.moex.com/iss/engines/futures/markets/forts/securities/SiZ6/candles.json?iss.meta=off&interval=60&limit=3'
# columns: ["open","close","high","low","value","volume","begin","end"]
```

Both confirm `forts/market.go`'s `issSecurityRow`/`issCandleRow` struct
tags and the SECID (short)/SHORTNAME (long) mapping are correct against
the live exchange, not just against the spec prose. `Si-12.26` is the
example symbol used throughout `examples/` for this reason — it is a
real, currently-listed instrument.

## 8. Next steps

See `docs/roadmap-2026-09-03.md`. In short: finish the SIMBA leftovers
(remaining captures, full Instruments feed, on-site probe, CI), build the
TWIME leg offline against the schema and certification samples, and write
the integration ADR for the consuming application; live checks follow the
test-circuit credentials and colocation.

### 7 декабря 2026 — исполнитель однократной пробы Т1

В `cmd/t1-disconnect` реализованы адресные операции контролируемого испытания и получение конкретного подтверждения через Recovery. На loopback проверены сетевые постановка Book-or-Cancel, обрыв, восстановление ответа и адресная отмена. Наблюдение через CGate и ограничение предварительно пустого среза описаны в [приватном чтении](plaza-private.md). Фактический результат испытания на Т1 находится в журнале запланированной кампании на qod-server.

## 15 декабря 2026 — контроль границ Historical Replay

В команде `simba-replay fetch` по умолчанию обе линии UDP должны подтвердить оба соседних номера. Если на одной линии полная пара есть, а на другой потерян хотя бы один сосед, для архивной проверки Т1 добавьте `-verify-range` к команде из раздела 10 декабря. Каждый сервер получает один запрос диапазона от N−1 до N+1. Нужны три пакета от каждого. Сверяем крайние с исходным UDP побайтно, средние между собой, проверяем SBE v10, сессию и границы времени. Публикуем также `before.packet` и `after.packet`. При наличии конфликтующей копии, дубликата, отсутствии полной пары на каждой из двух линий или неполном ответе подтверждение не публикуется. Восстановление после пропуска нескольких последовательных номеров требует нового снимка. Момент получения ответов нельзя переносить к пропуску.

Первая сертификация планируется для SPECTRA TWIME и SIMBA на Т1. ASTS рассматривается отдельно. Команда `go test -count=1 -v -run '^TestCertification' ./internal/twime` проверяет на локальном шлюзе постановку, адресное снятие, замену, раздельные массовые снятия и повтор последних пяти ответов. Строки журнала скрывают текстовые поля. Сессионные отказы не входят в повтор. [Спецификация](https://docshub.moex.com/docs/protocols/derivatives/twime/specification/session_level) · [Сценарий](https://docshub.moex.com/docs/certification/scenario_twime_spectra). Для внешней проверки остаются подключение к Recovery, полный журнал, анкета и согласованный состав команд.

Проверка 1-1 и 1-2 занимает минуту реального времени. Запустить `go test -tags moexcert -race -v -count=1 -run '^TestCertificationMinuteReconnect$' ./internal/twime`. Тест открывает только локальный шлюз, проверяет пустой NextSeqNo у клиентского Sequence, подтверждённое завершение и повторный вход. В TestCertificationMinuteReconnect, TestCertificationOrderFlow и TestCertificationRecovery журнал сверяет оба направления TCP, включая EstablishmentAck, Sequence, Retransmission и Terminate. Отдельная сессия имитатора для 3-1 и 3-2 запрашивает с номера 1 пять исполнений одной условной заявки. Приёмку скрытых полей, форму журнала и команды для выбранных инструментов согласовать до внешнего испытания.

Восстановление TWIME проверяет начало, количество и метку запроса. Равенство количества — защитное решение клиента. При превышении MaxRecoverMessages или несовпадении ответа клиент прекращает сессию. После закрытия Recovered проверять Err и Done. При обрыве во время повтора NextSeqNo после Done указывает на первый необработанный ответ. Синхронно ждать Send внутри обработчика нельзя. Проверка с разрывом посреди выдачи и повторным входом — `go test -race -count=10 -run '^TestRecovery' ./internal/twime`.

После неудачного наблюдения клиринга plaza-snapshot печатает в stderr строку clearing diagnostics. CLREvents считает видимые после подтверждения транзакции sys_events с момента ONLINE обеих подписок, CLRType3 — среди них события типа 3. InvalidID, WrongName, WrongSession и WrongDate могут относиться к одному событию. PARTType1 показывает число событий типа 1, PARTReady подтверждает принятие наблюдателем. Только успешно сформированный итоговый JSON подтверждает прохождение всех проверок.

### Диагностика пауз Plaza II на Т1

В локальной диагностической сборке наблюдателя к тегам `moex,cgate` добавить `plazadiag`. По завершении чтения stderr содержит `plaza diagnostics` для каждой подписки. Total охватывает все вызовы CGate, AfterOnline — вызовы после принятого ONLINE данной подписки до close или life. Ключи соответствуют числовым типам сообщений CGate. Для установленного заголовка STREAM_DATA равен 288, TN_COMMIT — 528, TN_ROLLBACK — 544, CLEARDELETED — 4369.

Received считает входящие вызовы до фильтрации, Delivered — обращения к обработчику, завершившиеся без ошибки. Последнее не гарантирует готовность счёта. Разница включает служебные сообщения, отфильтрованные таблицы и ошибки. MaxGapNS и MaxDeliveredGapNS измеряются монотонными часами между приёмами одного типа. При количестве меньше двух ноль не даёт оценки интервала. Хвост после последнего события проверять отдельно по LastUTC, LastDeliveredUTC и концу окна. В обычной сборке счётчики и вывод отключены. Порог свежести и правила наблюдения остаются прежними.

### TWIME на Т1, первый объём — фьючерсы

Перед Connect задать `cfg.TWIME.Journal = moex.NewTWIMEJournal(writer)` для отдельного файла прогона. По умолчанию запись отключена. Использовать закрытый локальный файл без перезаписи, после Close проверить Status журнала, Sync и Close файла. Вывод скрывает текстовые поля, включая раздел и логин. Для официального дня согласовать с MOEX маскирование и применимость 2-4…2-7. Строка исходящей команды фиксирует попытку. При ошибке передачи или записи журнал неполон. Нельзя повторно подавать заявку по факту ошибки журнала.

`Trading().CancelFutures(ctx, account)` применим только к TWIME и снимает все фьючерсные заявки обоих направлений на явно указанном семизначном буквенно-цифровом разделе из профиля. Пригоден для выделенного раздела без сторонних заявок. Число снятий сверяется с отдельными ответами и Plaza II. Прежняя команда CancelAllOrders по-прежнему включает все типы. Для репетиции с имитатором выполнить `go test -race -v -count=1 -run '^TestTWIMEFuturesScenario$' ./forts`.

`go build ./cmd/t1-cert` собирает отдельный клиент без торговых команд. Он открывает только Unix-сокеты существующего туннеля Т1 в /work/t1-phase. Требуются свободный тестовый логин MOEX_TWIME_LOGIN и новый путь журнала. Второй вход на занятый логин способен оборвать обе сессии. Режим session удерживает соединение минуту и входит повторно. last-five запрашивает последние пять на 9000. recovery передаёт пустой Sequence и запрашивает с 1 до N−1 на 9001. N фиксируется при EstablishmentAck. Если доступная история пустая или для recovery длиннее 1000 сообщений, результат отрицательный. Число и порядок ответов не заменяют сверку их содержимого с исходным журналом. При завершении с ошибкой сохранять частичный журнал отдельно. Повторить без Т1 можно через `go test -race -tags moexcert -count=1 -v ./cmd/t1-cert`.

### 2026-12-15 · локальный туннель и повтор исполнений TWIME

TWIMEConfig.UnixSocket выбирает абсолютный путь к локальному сокету при заданном Addr. При ошибке сокета перехода на TCP нет. Client запоминает исполнения с ненулевым TrdMatchID, кроме NullInt64, по сессии, инструменту и номеру заявки на время жизни клиента. При конфликте цены, стороны, объёма или остатка TWIMEFillConflict блокирует новые постановки и замены, оставляя отмену. Карта растёт с числом уникальных исполнений и не переживает перезапуск процесса. Для нового клиента нужна независимая сверка. Испытания только локальные.

В TestTWIMEImmediateFillOrder локальный шлюз передаёт отчёт до и после подтверждения. Остаток из подтверждения и отчёт больше не увеличивают CumQty дважды. До получения отчётов средняя цена учитывает только известные цены сделок. Использованная интерпретация OrderQty ещё требует проверки на Т1.
