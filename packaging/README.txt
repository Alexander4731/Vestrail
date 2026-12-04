Vestrail - Linux/macOS precompiled release

The application and web interface are already compiled. Do not run source build/install scripts.
Start with ./start.sh after configuring the database connection in config.json
(copy config.example.json and set your existing PostgreSQL connection).
Open http://localhost:8787 and set your administrator password on the first visit.

Unlike the self-contained Windows portable package, this package requires a running PostgreSQL.
Skills that use Node.js, Python or a browser also require their matching local runtimes.
The api-recon skill's production JavaScript dependencies are included; no npm install is
needed on startup. Supported API-recon Node.js versions start at 22.12.

Retain config.json, the database, data directory and its encryption key when backing up.
For a full-runtime portable local installation, use the Windows x64 package.
Third-party attribution is in LICENSE, THIRD_PARTY_NOTICES.md and the runtime/skill notices.
Source/build scripts: https://github.com/Alexander4731/Vestrail
