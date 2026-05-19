#ifndef TBA_H
#define TBA_H

#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ── Return codes ─────────────────────────────────────────────────────────── */
#define TBA_OK    0   /* Operation succeeded */
#define TBA_ERROR 1   /* Operation failed — call tba_errmsg() for details */
#define TBA_ROW   100 /* tba_step() found another row */
#define TBA_DONE  101 /* tba_step() has no more rows */

/* ── Column type codes ────────────────────────────────────────────────────── */
#define TBA_TYPE_NULL   0
#define TBA_TYPE_INT64  1
#define TBA_TYPE_DOUBLE 2
#define TBA_TYPE_TEXT   3

/* ── Opaque handle types ──────────────────────────────────────────────────── */
typedef struct TbaDb     TbaDb;
typedef struct TbaStmt   TbaStmt;
typedef struct TbaResult TbaResult;

/* ── Lifecycle ────────────────────────────────────────────────────────────── */

/**
 * Open or create a TiBeAtDB database at `path`.
 * Returns a handle, or NULL on failure.
 * The caller must call tba_close() when done.
 */
TbaDb *tba_open(const char *path);

/**
 * Close the database and free all resources.
 * After this call the handle is invalid.
 */
void tba_close(TbaDb *db);

/* ── Query execution ──────────────────────────────────────────────────────── */

/**
 * Prepare a SQL statement.
 * Returns a TbaStmt handle, or NULL on error.
 * The caller must call tba_finalize() when done.
 */
TbaStmt *tba_prepare(TbaDb *db, const char *sql);

/**
 * Execute a prepared statement.
 * Returns a TbaResult handle (even for DML/DDL with no rows), or NULL on error.
 * The caller must call tba_result_free() when done.
 */
TbaResult *tba_execute(TbaDb *db, TbaStmt *stmt);

/**
 * Convenience: prepare + execute + free in one call.
 * Suitable for DDL and DML statements that produce no rows.
 * Returns TBA_OK or TBA_ERROR.
 */
int tba_exec(TbaDb *db, const char *sql);

/**
 * Advance the result cursor to the next row.
 * Returns TBA_ROW when a row is available, TBA_DONE when exhausted.
 */
int tba_step(TbaResult *result);

/* ── Column metadata ──────────────────────────────────────────────────────── */

/** Number of columns in the result set. */
int tba_column_count(const TbaResult *result);

/**
 * Name of column `col` (0-based).
 * The returned pointer is valid until tba_result_free() is called.
 */
const char *tba_column_name(const TbaResult *result, int col);

/* ── Column value accessors ───────────────────────────────────────────────── */

/** Type code of the value in column `col` of the current row. */
int tba_column_type(const TbaResult *result, int col);

/** Value of column `col` as a 64-bit signed integer. */
int64_t tba_column_int64(const TbaResult *result, int col);

/** Value of column `col` as a double. */
double tba_column_double(const TbaResult *result, int col);

/**
 * Value of column `col` as a UTF-8 string.
 * The pointer is valid until the next tba_step() or tba_result_free() call.
 * Returns NULL if the column is not a text type.
 */
const char *tba_column_text(const TbaResult *result, int col);

/** Returns 1 if the value in column `col` is NULL, 0 otherwise. */
int tba_column_is_null(const TbaResult *result, int col);

/* ── Error handling ───────────────────────────────────────────────────────── */

/**
 * Returns the last error message as a null-terminated C string.
 * Valid until the next API call that might produce an error.
 * Returns NULL if no error has occurred.
 */
const char *tba_errmsg(const TbaDb *db);

/* ── Cleanup ──────────────────────────────────────────────────────────────── */

/** Free a prepared statement. After this call the handle is invalid. */
void tba_finalize(TbaStmt *stmt);

/** Free a result set. After this call the handle is invalid. */
void tba_result_free(TbaResult *result);

#ifdef __cplusplus
}
#endif

#endif /* TBA_H */
