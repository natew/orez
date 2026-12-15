const sqlite = require('./dist/sqlite3.js')

// node detects named exports from static assignments on module.exports
module.exports = sqlite
module.exports.Database = sqlite.Database
module.exports.SqliteError = sqlite.SqliteError
