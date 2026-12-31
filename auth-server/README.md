# Google OAuth auth-server for carcassonne.gg

Мінімальний сервер авторизації через Google з сесіями та SQLite.

Міграція класифікації турнірів `type / category`: `npm run migrate:tournament-classification`
за замовчуванням виконує read-only dry-run. Порядок backup, застосування перевіреного
плану та відкату: [runbook](../docs/tournament-classification-migration.md).

## 1) Що робить

- `GET /auth/google` - починає Google OAuth
- `GET /auth/google/callback` - завершує OAuth, створює сесію
- `GET /auth/me` - повертає поточного юзера
- `POST /auth/logout` - завершує сесію
- `GET /health` - healthcheck

## 2) Налаштування Google Cloud

1. Відкрийте Google Cloud Console: `APIs & Services`.
2. Створіть (або виберіть) project.
3. Налаштуйте `OAuth consent screen`:
   - User type: `External` (або `Internal`, якщо Google Workspace).
   - Додайте app name, support email, developer email.
   - Додайте scope: `email`, `profile`, `openid`.
   - Для тесту додайте ваші Google-акаунти в `Test users`.
4. Створіть OAuth credentials:
   - `Credentials` -> `Create Credentials` -> `OAuth client ID`.
   - Application type: `Web application`.
   - `Authorized JavaScript origins`:
     - `https://carcassonne.gg`
     - (для локалки) `http://localhost:8080`
   - `Authorized redirect URIs`:
     - `https://carcassonne.gg/auth/google/callback`
     - (для локалки) `http://localhost:3100/auth/google/callback`
5. Збережіть `Client ID` і `Client Secret`.

## 3) Локальний запуск

```bash
cd auth-server
cp .env.example .env
# заповніть .env реальними значеннями
npm install
npm start
```

## 4) ENV

- `PORT` - порт сервера, напр. `3100`
- `FRONTEND_ORIGIN` - origin фронтенду, напр. `https://carcassonne.gg`
- `SESSION_SECRET` - довгий випадковий секрет (мінімум 32 символи)
- `GOOGLE_CLIENT_ID` - з Google Cloud
- `GOOGLE_CLIENT_SECRET` - з Google Cloud
- `GOOGLE_CALLBACK_URL` - напр. `https://carcassonne.gg/auth/google/callback`
- `DB_PATH` - шлях до SQLite, напр. `./data/auth.sqlite`
- `PYTHON_BIN` - Python executable для maintenance-скриптів, за замовчуванням `python3`
- `NODE_ENV=production` - для secure cookie у проді

Глобальному адміністратору доступні такі endpoints очних турнірів:

- `/cities` — список, створення, редагування, архівація та відновлення міст;
- `/in-person-tournaments` — список і створення очних турнірів;
- `/in-person-tournaments/:id` — читання та редагування;
- `/in-person-tournaments/:id/publish` і `/cancel` — явні lifecycle-команди;
- `/in-person-tournaments/:id/admins` — керування організаторами турніру.

Призначеному організатору або глобальному адміністратору доступні:

- `/in-person-tournaments/accessible` — доступні для проведення турніри;
- `/in-person-tournaments/:id/participants` — склад, counters і readiness;
- `/in-person-tournaments/:id/participant-cities` — список і створення міст у зафіксованій асоціації локального турніру;
- `/in-person-tournaments/:id/start-check-in` — початок check-in;
- `/in-person-tournaments/:id/participants/:participantId/check-in` — підтвердження участі та номер жеребкування;
- `/in-person-tournaments/:id/check-in-readiness` — готовність до першого Swiss-раунду.
- `GET /in-person-tournaments/:id/swiss` — поточний Swiss-раунд, прогрес і остання актуальна standings revision;
- `POST /in-person-tournaments/:id/swiss/rounds/preview` — детермінований preview першого або наступного раунду з warnings;
- `POST /in-person-tournaments/:id/swiss/rounds/confirm` — атомарно створює draft round і matches, повторний запит повертає вже створений раунд;
- `POST /in-person-tournaments/:id/swiss/rounds/:roundId/publish` — публікує раунд retry-safe;
- `PUT /in-person-tournaments/:id/swiss/matches/:matchId/result` — зберігає повний поточний result/starter;
- `POST /in-person-tournaments/:id/swiss/rounds/:roundId/complete` — атомарно завершує раунд і записує нову standings revision.

Swiss organizer endpoints захищені `requireInPersonTournamentAdmin`. Формування нового раунду
заблоковане, доки поточний не завершено; загальна idempotency-таблиця не використовується.
Детальний контракт: [`../docs/in-person-swiss-workflow.md`](../docs/in-person-swiss-workflow.md).

Pure engine очного турніру розміщений у `src/in-person/engine.js`. Він не читає й не змінює БД: окремо валідує результати, рахує `swiss_standard_v1` та формує перший/наступні Swiss-раунди. Контракт input/output, формула Sonneborn–Berger і порядок deterministic fallback описані в `docs/in-person-engine.md`. Підключення engine до mutating API виконується на наступному етапі.

## 5) Реверс-проксі (nginx приклад)

Ідея: фронтенд і auth-server мають бути на одному домені (`carcassonne.gg`), тоді cookie працюють стабільніше.

```nginx
location /auth/ {
  proxy_pass http://127.0.0.1:3100;
  proxy_set_header Host $host;
  proxy_set_header X-Forwarded-Proto $scheme;
  proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
}

location /health {
  proxy_pass http://127.0.0.1:3100;
  proxy_set_header Host $host;
}
```

## 6) Підключення у фронтенді

`gg-html/login-popup.html` вже налаштований на:
- popup логін через `/auth/google`
- перевірку сесії через `/auth/me`
- вихід через `/auth/logout`

Якщо auth-server не на тому ж origin, задайте глобальну змінну перед цим скриптом:

```html
<script>window.AUTH_BASE_URL = "https://api.carcassonne.gg";</script>
```

## 7) Що ще потрібно від вас

1. Дати домен/піддомен для auth (рекомендовано той самий: `carcassonne.gg`).
2. Додати OAuth credentials у Google Cloud (див. крок 2).
3. Заповнити `.env` на сервері.
4. Запустити `auth-server` як systemd/pm2 сервіс.
5. Налаштувати HTTPS (обов'язково для прод cookie `secure`).

## 8) Оновлення Elo гравців з BGA

При старті `auth-server` таблиця `profiles` тепер автоматично отримує поля:

- `bga_elo INTEGER`
- `bga_elo_updated_at TEXT`

Python-скрипт для ручного оновлення одного гравця:

```bash
cd auth-server
python3 -m pip install requests python-dotenv
python3 run_update_player_elo.py --player-id 85016225
```

Альтернатива через shell-обгортку:

```bash
cd auth-server
./scripts/run_update_player_elo.sh --player-id 85016225
```

Як це працює:

- бере `profiles.id` як numeric BGA player id;
- читає сторінку `https://boardgamearena.com/playerstat?id=<id>&game=1`;
- зберігає Elo в `profiles.bga_elo`;
- ставить час успішного оновлення в `profiles.bga_elo_updated_at`.

Для майбутнього регулярного запуску по всіх профілях скрипт уже вміє працювати порціями:

```bash
cd auth-server
python3 run_update_player_elo.py --batch-size 50 --limit 200
```

У такому режимі він бере профілі з найстарішим `bga_elo_updated_at` першими, тому підходить для cron/systemd batch-run без одночасного проходу по всій таблиці.

Для запуску тільки по профілях без Elo (`bga_elo IS NULL`) є окремий режим:

```bash
cd auth-server
python3 run_update_player_elo.py --selection-mode only_null
```

`0` не вважається порожнім значенням, тому такі профілі цей режим не чіпає.

### systemd-таймери для Elo гравців

У репозиторії є готові юніти:

- `auth-server/systemd/update-player-elo-daily.service`
- `auth-server/systemd/update-player-elo-daily.timer`
- `auth-server/systemd/update-player-elo-missing.service`
- `auth-server/systemd/update-player-elo-missing.timer`

Логіка така:

- daily таймер запускає повне оновлення Elo щодня о `01:00 UTC`;
- після завершення full refresh запускається `python3 run_update_ratings.py --planned`;
- після повністю успішного daily запуску в таблицю `job_runs` записується `last_success_at` для `update-player-elo-daily`;
- hourly таймер запускає оновлення тільки для профілів з `bga_elo IS NULL` щогодини о `:05 UTC`;
- після hourly запуску `run_update_ratings.py --planned` викликається тільки якщо було оновлено хоча б одного гравця;
- обидва сервіси використовують спільний `flock`, тому не накладаються один на одного.

### Службова таблиця запусків

Для стану регулярних джобів використовується окрема таблиця `job_runs` в `auth.sqlite`.

Зараз туди пишеться:

- `job_name = 'update-player-elo-daily'`
- `last_success_at` = час останнього повністю успішного daily запуску

Подивитися значення можна так:

```bash
sqlite3 /home/carcassonne-gg/auth-server/data/auth.sqlite "SELECT job_name, last_success_at, last_status FROM job_runs ORDER BY job_name;"
```

Встановлення на сервері:

```bash
sudo cp auth-server/systemd/update-player-elo-daily.service /etc/systemd/system/
sudo cp auth-server/systemd/update-player-elo-daily.timer /etc/systemd/system/
sudo cp auth-server/systemd/update-player-elo-missing.service /etc/systemd/system/
sudo cp auth-server/systemd/update-player-elo-missing.timer /etc/systemd/system/
sudo chmod +x /home/carcassonne-gg/auth-server/scripts/run_update_player_elo_daily.sh
sudo chmod +x /home/carcassonne-gg/auth-server/scripts/run_update_player_elo_missing.sh
sudo systemctl daemon-reload
sudo systemctl enable --now update-player-elo-daily.timer
sudo systemctl enable --now update-player-elo-missing.timer
sudo systemctl status update-player-elo-daily.timer
sudo systemctl status update-player-elo-missing.timer
```

### Піковий BGA Elo 2026

Таблиця `profiles` при старті отримує поля:

- `bga_peak_elo_2026 INTEGER` — найкращий BGA Elo гравця за 2026 рік (`elo_after - 1300`, округлений);
- `bga_peak_elo_2026_updated_at TEXT` — час останнього успішного оновлення.

Значення рахує `run_update_profile_bga_peak_elo.py` через той самий сервіс `/get-elo-max`,
що й `google-sheets-scritps/getMaxElo.gs`. Великі періоди цей сервіс обробляє погано, тому рік
ділиться на три запити: січень–квітень, травень–серпень, вересень–грудень (межі — північ за
Києвом). У поле пишеться максимум із трьох. Якщо хоч один період завершився помилкою, значення
гравця не змінюється; якщо ігор у 2026 немає — поле стає `NULL`.

Потрібні змінні в `.env`: `BGA_STATS_API_BASE_URL` (те саме, що `URL_BASE` у Google Sheets) і
`BGA_STATS_API_TOKEN` (`TOKEN`). Необовʼязкові: `BGA_PEAK_ELO_HTTP_TIMEOUT_SECONDS` (180),
`BGA_PEAK_ELO_MIN_INTERVAL_MS` (1000), `BGA_PEAK_ELO_FETCH_ATTEMPTS` (3).

Ручний запуск на сайті: `Admin` → `Maintenance Scripts` → `Update Peak BGA Elo 2026`.
Гравців можна вибрати за позиціями в рейтингу GG Elo (наприклад, 1–50) або списком id через кому.
`Preview Players` показує, кого буде оновлено; за один запуск — не більше 500 гравців.

Запуск з консолі:

```bash
cd auth-server
python3 run_update_profile_bga_peak_elo.py --gg-rank-from 1 --gg-rank-to 50
python3 run_update_profile_bga_peak_elo.py --player-ids 85016225,84375106 --dry-run
```

## 9) Перерахунок GG Elo з локальних дуелей

При старті `auth-server` таблиця `profiles` автоматично отримує поля:

- `gg_base_elo REAL`
- `gg_elo REAL`
- `gg_elo_period_delta REAL`
- `gg_elo_updated_at TEXT`
- `gg_rating_position INTEGER`

Ручна перевірка без запису:

```bash
cd auth-server
python3 run_update_profile_gg_elo.py --dry-run
```

Якщо summary коректний, реальний перерахунок:

```bash
python3 run_update_profile_gg_elo.py
```

Для іншої SQLite-бази передай `--db-path /path/to/auth.sqlite`. Також доступна
shell-обгортка:

```bash
./scripts/run_update_profile_gg_elo.sh --dry-run
./scripts/run_update_profile_gg_elo.sh
```

Скрипт читає `gg_rating_base_date` і `gg_rating_delta_start_date` з
`system_settings`, послідовно обробляє рейтингові дуелі після базової дати та
оновлює GG Elo, period delta, позиції активних гравців і Elo snapshots дуелей.
Після успішного реального перерахунку він записує поточну UTC-дату в
`gg_rating_last_update_date`; цю дату також можна змінити вручну в
`Admin` → `System Settings`. Dry-run і `Check Duels` дату не змінюють.
У dry-run summary є два зрізи `duel_statistics`: від базової дати та від дати
початку delta, згруповані за `tournament_id` або `challenge_period_id`.

Той самий workflow доступний адміну на сайті:

1. Відкрити `Admin` → `Maintenance Scripts`.
2. Запустити `Recalculate Player GG Elo Ratings`.
3. За потреби змінити `gg_rating_delta_start_date` і натиснути `Check Duels`.
4. Перевірити обидва зрізи дуелей і підтвердити `Recalculate GG Elo`.

API запуску захищений роллю admin, не дозволяє одночасні запуски та повторно
звіряє обидві дати перед реальним оновленням. Перевірка дуелей, збереження
delta-дати та перерахунок рейтингу не створюють записи в `audit_trail`.

## 10) GG-рейтинг дуелей і матчів

Таблиця `duels` автоматично отримує поля:

- `gg_rating_full REAL` — повне дробове значення;
- `gg_rating INTEGER` — значення, округлене за тим самим принципом, що й `rating`.

Під час створення дуелі в Ranking-турнірі рейтинг обчислюється з
`profiles.gg_elo` обох гравців за формулою Google Sheets із перцентилями
15% і 95% усіх числових GG Elo активних профілів. Це працює для відкритих
лайнапів, публікації Blind-лайнапів і прийняття Challenge-запитів.
Для нерейтингових турнірів обидва GG-поля нових дуелей залишаються `NULL`.
Під час збереження `Planned`-дуелей турніру через bulk-upsert GG-рейтинг
перераховується, зокрема коли додається другий гравець або змінюється лайнап.
Завершені дуелі зберігають зафіксований рейтинг.

Таблиця `matches` автоматично отримує поле `gg_rating INTEGER`.
Для Ranking-турнірів типу `Teams` воно обчислюється після збереження лайнапів
або публікації Blind-лайнапів як округлене середнє квадратичне
`gg_rating_full` усіх невидалених дуелей матчу — за тим самим принципом,
що й наявне поле `rating`. Рейтинг матчу також оновлюється під час звичайного
перерахунку агрегатів матчу. Якщо дуелей немає або хоча б одна не має повного
GG-рейтингу, результат — `NULL`.
Міграція схеми не перераховує наявні дані. Відображення в UI не додається.

Для перерахунку лише наявних `Planned`-дуелей Ranking-турнірів та
`Planned`-матчів Ranking-турнірів типу `Teams`:

```bash
cd /home/carcassonne-gg/auth-server

# Перевірка: показує кількості, відкочує всі зміни даних і схеми
node src/update-planned-tournament-gg-ratings.js --db-path ./data/auth.sqlite --dry-run

# Запис у базу
node src/update-planned-tournament-gg-ratings.js --db-path ./data/auth.sqlite
```

Спочатку оновлюються `duels.gg_rating_full` і `duels.gg_rating`, потім
`matches.gg_rating`. Відбір визначається `tournaments.ranking = 1`;
для дуелей матчу використовується турнір батьківського матчу.
Статус перевіряється окремо для дуелей і матчів: завершені записи не
оновлюються, але збережені рейтинги завершених дуелей входять до агрегату
їхнього `Planned`-матчу. Видалені записи та нерейтингові турніри пропускаються.
Скрипт додає відсутні GG-поля, працює в одній транзакції та не змінює
`updated_at`, `updated_by` чи аудит. Повторний запуск дозволений.
Якщо бракує Elo одного з гравців, рейтинг дуелі буде `NULL`;
якщо бракує рейтингу дуелі або дуелей немає — рейтинг матчу буде `NULL`.
Ці випадки відображаються в лічильниках `duels_without_player_gg_elo` та
`matches_without_complete_ratings`. Якщо числових GG Elo немає взагалі,
скрипт завершується помилкою без змін.
Без `--db-path` використовується `DB_PATH`, потім `AUTH_SQLITE_PATH`,
потім `data/auth.sqlite`; відносні шляхи рахуються від `auth-server`.

Ручний перерахунок наявних дуелей старим Python-скриптом (без відбору за
Ranking і без оновлення матчів):

```bash
cd auth-server

# одна дуель (параметр можна повторювати)
python3 run_update_gg_duel_ratings.py --duel-id DUEL_ID

# усі Planned
python3 run_update_gg_duel_ratings.py --status Planned

# усі challenge-дуелі
python3 run_update_gg_duel_ratings.py --source-type challenge

# усі дуелі турніру
python3 run_update_gg_duel_ratings.py --tournament-id CCL-2026

# усі з порожнім gg_rating_full
python3 run_update_gg_duel_ratings.py --missing
```

Фільтри можна комбінувати — тоді вони застосовуються через `AND`. Для
перевірки без запису є `--dry-run`. Скрипт змінює тільки `gg_rating_full` і
`gg_rating`, не змінюючи `updated_at`, `updated_by` та аудит.

Альтернативний запуск через shell-обгортку:

```bash
./scripts/run_update_gg_duel_ratings.sh --missing
```

## 11) Регулярний фікс статусів матчів і дуелей

Є окремий maintenance-скрипт:

```bash
cd auth-server
python3 run_fix_matches_and_duels.py
```

Або через shell-обгортку:

```bash
cd auth-server
./scripts/run_fix_matches_and_duels.sh
```

Що він робить зараз:

- для `duels` перераховує статус по часу і результату:
  `Planned` до старту, `In progress` під час вікна дуелі, `Done` коли хтось набрав потрібну кількість партій, `Error` після завершення вікна часу для всіх нерозв'язаних дуелей;
- для `matches` перераховує `dw1`, `dw2`, `gw1`, `gw2` і статус із агрегатів дуелей;
- якщо у матчу є хоча б одна `Error` дуель або прострочена нерозв'язана дуель, матч стає `Error`;
- якщо матч/дуель у майбутньому, але вже має не `Planned` статус або заповнені рахунки, скрипт повертає їх у консистентний стан.

Безпечна перевірка без запису:

```bash
cd auth-server
python3 run_fix_matches_and_duels.py --dry-run
```

Приклад cron на запуск щогодини:

```cron
0 * * * * cd /path/to/carcassonne-gg/auth-server && /usr/bin/env python3 run_fix_matches_and_duels.py >> /var/log/carcassonne-fix-matches-and-duels.log 2>&1
```

### systemd-варіант на запуск раз на годину

У репозиторії є готові файли:

- `auth-server/systemd/fix-matches-and-duels.service`
- `auth-server/systemd/fix-matches-and-duels.timer`

Встановлення на сервері:

```bash
sudo cp auth-server/systemd/fix-matches-and-duels.service /etc/systemd/system/
sudo cp auth-server/systemd/fix-matches-and-duels.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now fix-matches-and-duels.timer
sudo systemctl status fix-matches-and-duels.timer
```

## 12) Прибирання тимчасових каталогів Chromium

Якщо headless Chromium аварійно завершується, у `/tmp` можуть залишатися каталоги виду:

- `org.chromium.Chromium.scoped_dir.*`
- `carcassonne-chrome-profile-*`

Для регулярного cleanup у репозиторії є готові файли:

- `auth-server/scripts/run_cleanup_chrome_tmp.sh`
- `auth-server/systemd/cleanup-chrome-tmp.service`
- `auth-server/systemd/cleanup-chrome-tmp.timer`

Поточна політика:

- таймер запускається кожні `6h`;
- видаляються тільки каталоги в `/tmp`, старші за `6h`.

Встановлення на сервері:

```bash
sudo cp auth-server/systemd/cleanup-chrome-tmp.service /etc/systemd/system/
sudo cp auth-server/systemd/cleanup-chrome-tmp.timer /etc/systemd/system/
sudo chmod +x /home/carcassonne-gg/auth-server/scripts/run_cleanup_chrome_tmp.sh
sudo systemctl daemon-reload
sudo systemctl enable --now cleanup-chrome-tmp.timer
sudo systemctl status cleanup-chrome-tmp.timer
```

Ручний запуск:

```bash
sudo systemctl start cleanup-chrome-tmp.service
journalctl -u cleanup-chrome-tmp.service -n 100 --no-pager
```

## 13) WTCOC sync probe

Для WTCOC є окремий ручний CLI-скрипт, який поки не записує дані в БД, а робить live fetch із WTCOC API та показує:

- скільки матчів / дуелей вже є в API;
- чи є `time_utc`, лайнапи, результати;
- чи мапляться назви команд у локальні `teams`;
- яких полів ще бракує для безпечного upsert у `matches` / `duels`.

Файли:

- `auth-server/run_sync_wtcoc_matches.py`
- `auth-server/scripts/run_sync_wtcoc_matches.sh`
- `auth-server/sync_wtcoc_matches/README.md`

Приклад запуску:

```bash
cd auth-server
python3 run_sync_wtcoc_matches.py --db-path ./data/auth.sqlite --tournament-id WTCOC-2026
```

Або через wrapper:

```bash
auth-server/scripts/run_sync_wtcoc_matches.sh --db-path ./auth-server/data/auth.sqlite --tournament-id WTCOC-2026
```

Фільтр одного WTCOC матчу:

```bash
python3 run_sync_wtcoc_matches.py --db-path ./data/auth.sqlite --tournament-id WTCOC-2026 --match-id 1
```

Запис у БД:

```bash
python3 run_sync_wtcoc_matches.py --db-path ./data/auth.sqlite --tournament-id WTCOC-2026 --apply
```

## 14) Telegram alerts for server health

У репозиторії є готовий health-check, який надсилає Telegram alerts для:

- переповнення диска;
- неактивних timer-ів або failed service-ів;
- нових `tab crashed` у `update-duels.log`.

Файли:

- `auth-server/scripts/run_server_alerts.sh`
- `auth-server/systemd/server-alerts.service`
- `auth-server/systemd/server-alerts.timer`

Налаштування в `.env`:

```env
TELEGRAM_BOT_TOKEN=
TELEGRAM_CHAT_ID=
ALERT_DISK_USED_PERCENT=90
ALERT_DISK_MOUNTS=/
ALERT_UNITS="update-duels.timer cleanup-chrome-tmp.timer publish-secret-lineups.timer"
ALERT_UPDATE_DUELS_LOG=/var/log/carcassonne/update-duels.log
ALERT_LOG_PATTERN=tab crashed
ALERT_LOG_PERSISTENCE_MINUTES=10
ALERT_LOG_MIN_MATCHES=2
```

Що робить зараз:

- перевіряє вказані mount points через `df`;
- для `.timer` юнітів очікує стан `active`;
- для `.service` юнітів шле alert тільки при `failed`;
- для `tab crashed` шле alert тільки якщо проблема повторюється щонайменше `10` хвилин, а не від разового збою;
- зберігає state у `auth-server/monitoring-state`, щоб не спамити однаковими alert-ами щоп'ять хвилин.

Встановлення на сервері:

```bash
sudo cp auth-server/systemd/server-alerts.service /etc/systemd/system/
sudo cp auth-server/systemd/server-alerts.timer /etc/systemd/system/
sudo chmod +x /home/carcassonne-gg/auth-server/scripts/run_server_alerts.sh
sudo systemctl daemon-reload
sudo systemctl enable --now server-alerts.timer
sudo systemctl status server-alerts.timer
```

Ручний запуск:

```bash
sudo systemctl start server-alerts.service
journalctl -u server-alerts.service -n 100 --no-pager
```

## 15) Публікація закритих лайнапів

Капітанські лайнапи `Blind`-матчів зберігаються окремо від `duels`. Щохвилинний
publisher створює публічні дуелі тільки коли дедлайн настав і обидві команди
подали по 5 гравців. Якщо друга команда подає склад після дедлайну, публікація
також виконується одразу в API-транзакції.

Ручний запуск:

```bash
cd auth-server
npm run publish:blind-lineups
```

Встановлення timer-а на сервері:

```bash
sudo cp auth-server/systemd/publish-secret-lineups.service /etc/systemd/system/
sudo cp auth-server/systemd/publish-secret-lineups.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now publish-secret-lineups.timer
sudo systemctl status publish-secret-lineups.timer
```

Перегляд останніх запусків:

```bash
journalctl -u publish-secret-lineups.service -n 100 --no-pager
```

## 16) Оновлення BGA-даних профілів з Admin

Maintenance script `profile-bga-data` зберігає кожен запуск і результати пачок у
SQLite-таблицях `admin_script_runs` та `admin_script_run_batches`. Сторінка Admin
відновлює останній запуск після перезавантаження. Незавершений запуск після
рестарту auth-server позначається як `interrupted`.

Останні запуски:

```bash
sqlite3 /home/carcassonne-gg/auth-server/data/auth.sqlite "SELECT id, script_id, status, candidate_count, processed, started_at, finished_at, error FROM admin_script_runs WHERE script_id = 'profile-bga-data' ORDER BY datetime(started_at) DESC;"
```

Пачки конкретного запуску:

```bash
sqlite3 /home/carcassonne-gg/auth-server/data/auth.sqlite "SELECT batch_number, requested, processed, updated, unchanged, removed, failed, results_json FROM admin_script_run_batches WHERE run_id = 'RUN_ID' ORDER BY batch_number;"
```

Після завершення кожної пачки в `profiles.bga_data_updated_at` записується
UTC-час обробки для всіх профілів цієї пачки, навіть якщо nickname, avatar або
status не змінилися чи BGA-запит завершився помилкою.

Опція `bga_data_updated_before` обмежує запуск профілями, для яких
`bga_data_updated_at` порожнє або строго раніше заданого UTC date/time. Профілі,
оновлені в момент відсічення або після нього, пропускаються. Порожня опція не
застосовує фільтр за датою.

### Аватари для Google Sheets

`google-sheets-scritps/getUserAvatar.gs` спочатку бере збережений аватар із
`GET /profiles/public`. Якщо профілю/аватара немає або запит не вдався, він
використовує `GET /bga/player-avatar?player=95236669` (ID або точний BGA-нік).
Резервний endpoint читає BGA через наявну авторизовану BGA-сесію й не створює
та не змінює профілі в SQLite. Аватар повертається в початковому форматі BGA;
Apps Script формує URL за тією самою логікою, що й сайт.

Для резервного шляху потрібно розгорнути `src/server.js`,
`src/bga-player-avatar.js` і `get_bga_player_avatar.py` та перезапустити
auth-server. Використовуються поточні `PYTHON_BIN`, BGA credentials та Python
dependencies сервера; окремий токен для Sheets не потрібен.

Для `/bga/player-avatar` додайте правило всередині nginx `server` для
`api.carcassonne.gg`, перед `location / { return 404; }`:

```nginx
location = /bga/player-avatar { proxy_pass http://127.0.0.1:3100; proxy_http_version 1.1; proxy_set_header Host $host; proxy_set_header X-Real-IP $remote_addr; proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for; proxy_set_header X-Forwarded-Proto $scheme; }
```

Після збереження перевірте конфіг і застосуйте його:

```bash
sudo nginx -t && sudo systemctl reload nginx
```

Коментарі (`GET /comments`, `POST /comments`, `src/comments.js`; переписка в кейсах, далі й в інших записах)
теж потребують правила в тому ж `server`:

```nginx
location /comments { proxy_pass http://127.0.0.1:3100; proxy_http_version 1.1; proxy_set_header Host $host; proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for; proxy_set_header X-Forwarded-Proto $scheme; }
```

Без нього nginx відповідає `404` без CORS-заголовків, і сторінка кейсу показує «Network error».

Endpoint `/bga/player-avatar` публічний, кешує успішні відповіді на годину та допускає лише один
активний BGA lookup. Зайнятість повертає HTTP 429 з `Retry-After: 2`.
Apps Script повторює такий запит один раз через 2 секунди й також кешує BGA URL
на годину. Для діапазонів робиться один запит до `/profiles/public`, повторні
гравці використовують спільний резервний результат. Для гравців без кешу
використовуйте невеликі діапазони через обмежений час виконання Sheets.

```excel
=getUserAvatar(A2)
=getUserAvatar("ep45")
=getUserAvatar(95236669)
=getUserAvatar(A2:A10)
=IMAGE(getUserAvatar(A2))
```

## 17) Systemd timers для BGA replay

Replay-черга має спільний шаблонний service і три незалежні timers:

- `systemd/bga-replay-worker@.service`;
- `systemd/bga-replay-fresh.timer` — кожні 2 хвилини;
- `systemd/bga-replay-archive-follow-up.timer` — щохвилини, лише для historical
  записів, для яких уже було замовлено BGA-архів;
- `systemd/bga-replay-historical.timer` — кожні 15 хвилин.

Початкове встановлення навмисно не вмикає timers:

```bash
cd /home/carcassonne-gg/auth-server
sudo cp systemd/bga-replay-worker@.service /etc/systemd/system/
sudo cp systemd/bga-replay-fresh.timer /etc/systemd/system/
sudo cp systemd/bga-replay-archive-follow-up.timer /etc/systemd/system/
sudo cp systemd/bga-replay-historical.timer /etc/systemd/system/
sudo cp systemd/bga-replay-worker.logrotate /etc/logrotate.d/bga-replay-worker
sudo systemctl daemon-reload
sudo systemctl disable --now \
  bga-replay-fresh.timer \
  bga-replay-archive-follow-up.timer \
  bga-replay-historical.timer
```

Спочатку потрібно перевірити чергу й бюджет та виконати один ручний smoke test:

```bash
./.venv/bin/python retry_pending_game_replays.py \
  --queue-class fresh --limit 1
```

Після перевірки спочатку вмикається тільки fresh:

```bash
sudo systemctl enable --now bga-replay-fresh.timer
```

Archive follow-up і historical вмикаються окремо після спостереження за fresh:

```bash
sudo systemctl enable --now \
  bga-replay-archive-follow-up.timer \
  bga-replay-historical.timer
```

Усі режими використовують спільний lock, персистентний rolling budget і не
виконують більше трьох `logs.html` за один запуск. Лог записується до
`/var/log/carcassonne/bga-replay-worker.log`. Детальні preview-запити до SQLite
наведені в `update_matches/README.md`.

`archive-follow-up` не змінює `game_replays.queue_class`: записи та BGA-запити
залишаються `historical`, тому не використовують fresh reserve. Цей режим не
обробляє звичайний historical backlog і завжди поступається due fresh-записам.

Затримка повторної перевірки щойно замовленого BGA-архіву зберігається в
`system_settings` під ключем `bga_replay_archive_retry_minutes`. Початкове
значення — `2`, допустимий діапазон — `1–60`; змінити його можна в
`Admin` → `System Settings`. Додавати цей параметр у `.env` не потрібно.

## 18) Admin monitoring для BGA replay

У `gg-html/admin.html` глобальним адміністраторам доступний розділ
`BGA Replay Queue`. Він показує fresh/historical черги, rolling-24h використання
кожного BGA-акаунта, ефективні ліміти, cooldown-и та повну історію тимчасових
budget override-ів.

Внутрішній admin-only API:

```text
GET    /admin/bga-replay-budget
POST   /admin/bga-replay-budget/overrides
POST   /admin/bga-replay-budget/errors/{gameId}/retry
POST   /admin/bga-replay-budget/fallback/enqueue-all
POST   /admin/bga-replay-budget/fallback/{gameId}/retry
DELETE /admin/bga-replay-budget/overrides/{id}
```

Новий override атомарно відкликає попередній активний запис для вибраних
акаунтів. Historical boost, тимчасовий total limit, expiry та причина
перевіряються сервером; відкликані й прострочені записи не видаляються.
Error-записи та готові реплеї, що залишилися на fallback-кольорах після
автоматичного оновлення, можна повторно запустити вручну. Окремий fallback можна
оновити негайно через manual budget, а bulk-дія ставить усі такі записи в due
historical-чергу. Повторне оновлення не приховує вже готовий реплей.

## 19) Публічний API даних (players, games, duels, matches)

Код: `src/public-data-api.js`, тести: `src/public-data-api.test.js`. Опис для зовнішніх користувачів: `docs/public-data-api.md`.

- Ендпоінти `GET /public/api/v1/{players,tournaments,matches,duels,games}`: сторінки з курсором, фільтри `tournament_id`, `match_id`, `duel_id`, `player_id`, `association`, `stage`, `status`, `source_type`, `updated_since`. `players` віддає профілі з GG Elo та BGA Elo; `updated_since` для нього не діє. Для games є `include=events` (сирі події реплею, до 50 рядків на сторінку).
- Знімки: `GET /public/api/v1/snapshots` та `.../snapshots/<file>`. Це gzip NDJSON у `PUBLIC_API_SNAPSHOT_DIR`. Основні датасети перебудовуються кожні `PUBLIC_API_SNAPSHOT_INTERVAL_MINUTES`, файл із подіями раз на `PUBLIC_API_EVENTS_SNAPSHOT_INTERVAL_HOURS`. Перший запуск відбувається через 2 хвилини після старту сервера, якщо знімки застарілі.
- Доступ є лише з ключем. Ключ видає адмін у розділі **Admin → Public API Keys**. Повний ключ показується один раз, у таблиці `api_keys` зберігається тільки SHA-256. Відкликання діє одразу.
- Захист від навантаження: ліміт запитів на хвилину для кожного ключа (за замовчуванням 60, задається в адмінці), окремий ліміт завантажень знімків на годину, кеш однакових запитів на 30 секунд, не більше `PUBLIC_API_MAX_CONCURRENT_QUERIES` одночасних запитів до SQLite (черга до 50, далі 503).
- Назовні не віддаються тестові турніри, матчі й дуелі (`is_test`), видалені записи, дуелі Blind-матчів до публікації складів, службові поля (`created_by`, `updated_by`, `results_last_error`, `cancellation_reason`, тощо) і контакти гравців.
- CORS не змінювався: API розраховано на скрипти й сервери. Запити з браузера з чужого домену блокуються наявним CORS-правилом.

## 20) Технічний юзер GG Bot

Код: `src/gg-bot.js`. Сервер сам створює юзера під час старту, якщо його ще немає: `users.google_id = 'system:gg-bot'`, `admin = 1`, без email. Увійти під ним через Google неможливо.

- **Увійти:** Admin → Users → фільтр за ім'ям `GG Bot` → View → **Log in as this user**. Вийти: **Exit GG view** у меню юзера. В Audit Trail такі дії мають і справжнього адміна (`By`), і бота (`As: GG Bot`).
- **Автор записів:** у `created_by` / `updated_by` / `deleted_by` пишеться `GG Bot`, у колонках `*_user_id` — `users.id` бота. У публічних новинах автор показується як `GG Bot` без посилання на сторінку гравця.
- **Профілю гравця бот не має**, тому не потрапляє у списки гравців і рейтинги. Дії, що потребують профілю (Challenge-заявки, голосування тощо), для нього недоступні.
- **Player Hub** працює як для глобального адміна, News доступні одразу: `/auth/me` віддає для бота `profile.id = 'GG Bot'` (`player_id` порожній). Додавати його в News Editors не потрібно: глобальний адмін має доступ до всіх новин.
- **У скриптах:** `created_by = 'GG Bot'`, а id юзера — `SELECT id FROM users WHERE google_id = 'system:gg-bot'`.
