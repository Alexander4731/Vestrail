Vestrail - Windows portable release (x64)

1. Extract the COMPLETE ZIP into a folder you can write to. Do not run inside the ZIP.
2. Double-click start.bat. No Go, npm, global Node.js, Python or PostgreSQL installation is needed.
3. The local database is initialized automatically. Your browser opens http://127.0.0.1:8787.
4. On the first visit, set the administrator password. Configure a model in the UI before running tasks.

Keep this window open while using Vestrail. Double-click start.bat again to reopen the UI.
The package includes application binaries and the required PostgreSQL, Node.js, Python and Chrome
runtimes. It does not compile the application or download build dependencies on first launch.

If startup fails, the window stays open. Read the error and data/logs/launcher-error.log;
database diagnostics are in data/logs/postgresql.log. If ports 8787/8788 are occupied, close the
conflicting application or run: start.bat -addr=127.0.0.1:8797 -proxy=127.0.0.1:8798

Do not delete config.json or data. They contain your database, configuration and encryption key.
For backup or migration, stop Vestrail and retain the complete application folder.
Source code and build scripts are separate: https://github.com/Alexander4731/Vestrail
Third-party notices and licenses remain in LICENSE and the runtime/skills directories.
