// aranet4-read: print the latest or oldest N Aranet4 measurements from the
// local SQLite archive, in the same markdown table get_recent_data returns.
// The database is opened read-only and never created or modified.
#define _POSIX_C_SOURCE 200809L
#include <errno.h>
#include <math.h>
#include <sqlite3.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#define MAX_LIMIT 10000000L

static const char usage[] =
    "usage: aranet4-read [-n N] [--oldest] [--utc] [DATABASE]\n"
    "  -n N       number of measurements, 1..10000000 (default 20)\n"
    "  --oldest   first N measurements instead of the latest N\n"
    "  --utc      print UTC times (use_local_tz: false); default is local time\n"
    "  DATABASE   SQLite archive; defaults to $DB_PATH\n";

// Like Python's repr(float) for any sensor reading (a few extreme doubles can
// get one more digit): shortest round-trip digits, fixed notation for
// 1e-4 <= |v| < 1e16, scientific with a 2+ digit exponent otherwise.
static void format_real(double v, char *out, size_t size) {
    if (isnan(v)) { snprintf(out, size, "nan"); return; }
    if (isinf(v)) { snprintf(out, size, v < 0 ? "-inf" : "inf"); return; }
    char sci[40];
    for (int p = 1; p <= 17; p++) {
        snprintf(sci, sizeof sci, "%.*e", p - 1, v);
        if (strtod(sci, NULL) == v) break;
    }
    // sci is [-]d[.ddd]e[+-]xx
    const char *s = sci;
    int negative = *s == '-';
    if (negative) s++;
    char digits[20];
    int n = 0;
    for (; *s != 'e'; s++)
        if (*s != '.') digits[n++] = *s;
    int exponent = atoi(s + 1);
    while (n > 1 && digits[n - 1] == '0') n--;
    digits[n] = '\0';
    int point = exponent + 1;  // digits before the decimal point
    char *o = out;
    char *end = out + size;
    if (negative) *o++ = '-';
    if (point > -4 && point <= 16) {
        if (point <= 0) {
            o += snprintf(o, (size_t)(end - o), "0.");
            for (int i = 0; i < -point; i++) *o++ = '0';
            snprintf(o, (size_t)(end - o), "%s", digits);
        } else if (point >= n) {
            o += snprintf(o, (size_t)(end - o), "%s", digits);
            for (int i = n; i < point; i++) *o++ = '0';
            snprintf(o, (size_t)(end - o), ".0");
        } else {
            snprintf(o, (size_t)(end - o), "%.*s.%s", point, digits, digits + point);
        }
    } else {
        int e = point - 1;
        o += snprintf(o, (size_t)(end - o), "%c", digits[0]);
        if (n > 1) o += snprintf(o, (size_t)(end - o), ".%s", digits + 1);
        snprintf(o, (size_t)(end - o), "e%c%02d", e < 0 ? '-' : '+', e < 0 ? -e : e);
    }
}

// Seconds that Python's datetime.fromtimestamp() shows with %S: the value is
// rounded half-even to microseconds, then the fraction is dropped.
static int timestamp_seconds(sqlite3_stmt *rows, int col, time_t *out) {
    switch (sqlite3_column_type(rows, col)) {
    case SQLITE_INTEGER:
        *out = (time_t)sqlite3_column_int64(rows, col);
        return 0;
    case SQLITE_FLOAT: {
        double whole, frac = modf(sqlite3_column_double(rows, col), &whole);
        frac = nearbyint(frac * 1e6);  // default rounding mode: half-even
        if (frac >= 1e6) whole += 1;
        else if (frac < 0) whole -= 1;
        if (!(whole > -1e15 && whole < 1e15)) return -1;
        *out = (time_t)whole;
        return 0;
    }
    default:
        return -1;
    }
}

static int print_value(sqlite3_stmt *rows, int col) {
    char buf[64];
    switch (sqlite3_column_type(rows, col)) {
    case SQLITE_NULL:
        fputs("None", stdout);
        return 0;
    case SQLITE_INTEGER:
        printf("%lld", (long long)sqlite3_column_int64(rows, col));
        return 0;
    case SQLITE_FLOAT:
        format_real(sqlite3_column_double(rows, col), buf, sizeof buf);
        fputs(buf, stdout);
        return 0;
    case SQLITE_TEXT:
        fwrite(sqlite3_column_text(rows, col), 1, (size_t)sqlite3_column_bytes(rows, col), stdout);
        return 0;
    default:
        fputs("aranet4-read: unsupported BLOB value\n", stderr);
        return -1;
    }
}

// Returns 0 on success, 1 on error. Prints "No data found" for no rows,
// like the get_recent_data MCP tool.
static int emit(sqlite3_stmt *rows) {
    static const char header[] = "timestamp | temperature | humidity | pressure | CO2";
    int rc, count = 0;
    while ((rc = sqlite3_step(rows)) == SQLITE_ROW) {
        if (!count++) {
            puts(header);
            for (size_t i = 0; i < sizeof header - 1; i++) putchar('-');
            putchar('\n');
        }
        time_t instant;
        struct tm local;
        char stamp[64];
        if (timestamp_seconds(rows, 0, &instant) || !localtime_r(&instant, &local) ||
            !strftime(stamp, sizeof stamp, "%Y-%m-%d %H:%M:%S %z", &local)) {
            fputs("aranet4-read: invalid measurement timestamp\n", stderr);
            return 1;
        }
        fputs(stamp, stdout);
        for (int i = 1; i < 5; i++) {
            fputs(" | ", stdout);
            if (print_value(rows, i)) return 1;
        }
        putchar('\n');
    }
    if (rc != SQLITE_DONE) {
        fprintf(stderr, "aranet4-read: %s\n", sqlite3_errmsg(sqlite3_db_handle(rows)));
        return 1;
    }
    if (!count) puts("No data found");
    return fflush(stdout) == EOF || ferror(stdout);
}

int main(int argc, char **argv) {
    long limit = 20;
    int oldest = 0;
    const char *path = NULL;
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (!strcmp(a, "--oldest")) oldest = 1;
        else if (!strcmp(a, "--utc")) {
            if (setenv("TZ", "UTC", 1)) return 1;
        } else if (!strcmp(a, "-h") || !strcmp(a, "--help")) {
            fputs(usage, stdout);
            return 0;
        } else if (!strcmp(a, "-n") && i + 1 < argc) {
            const char *v = argv[++i];
            char *end;
            errno = 0;
            limit = strtol(v, &end, 10);
            if (!*v || *end || v[strspn(v, "0123456789")] || errno || limit < 1 || limit > MAX_LIMIT) {
                fputs(usage, stderr);
                return 2;
            }
        } else if (a[0] != '-' && !path) path = a;
        else {
            fputs(usage, stderr);
            return 2;
        }
    }
    if (!path) path = getenv("DB_PATH");
    if (!path || !*path) {
        fputs(usage, stderr);
        return 2;
    }
    char *expanded = NULL;
    if (path[0] == '~' && path[1] == '/' && getenv("HOME")) {
        const char *home = getenv("HOME");
        expanded = malloc(strlen(home) + strlen(path));
        if (!expanded) return 1;
        sprintf(expanded, "%s%s", home, path + 1);
        path = expanded;
    }
    tzset();

    sqlite3 *db = NULL;
    sqlite3_stmt *rows = NULL;
    sqlite3_value *device = NULL;
    int status = 1;
    // Read-only: never creates or changes the database file.
    if (sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, NULL) != SQLITE_OK) goto error;
    sqlite3_busy_timeout(db, 5000);  // the fetch job may be committing

    // Probe and read inside one snapshot. If the smallest and largest device in
    // the (device, timestamp) primary key are the same non-NULL value, filter on
    // it so SQLite walks that index and stops after N rows. Otherwise (several
    // devices, a NULL device, or no rows) run the original unfiltered query.
#ifndef ARANET4_NO_INDEX_PROBE
    if (sqlite3_exec(db, "BEGIN", NULL, NULL, NULL) != SQLITE_OK) goto error;
    if (sqlite3_prepare_v2(db,
            "SELECT first, first IS last FROM ("
            "SELECT (SELECT device FROM measurements ORDER BY device LIMIT 1) AS first, "
            "(SELECT device FROM measurements ORDER BY device DESC LIMIT 1) AS last)",
            -1, &rows, NULL) != SQLITE_OK || sqlite3_step(rows) != SQLITE_ROW)
        goto error;
    if (sqlite3_column_type(rows, 0) != SQLITE_NULL && sqlite3_column_int(rows, 1)) {
        device = sqlite3_value_dup(sqlite3_column_value(rows, 0));
        if (!device) goto error;
    }
    sqlite3_finalize(rows);
    rows = NULL;
#endif

    char sql[256];
    snprintf(sql, sizeof sql,
        "SELECT timestamp, temperature, humidity, pressure, CO2 FROM measurements "
        "WHERE %s timestamp <= ?1 ORDER BY timestamp %s LIMIT ?2",
        device ? "device = ?3 AND" : "", oldest ? "ASC" : "DESC");
    if (sqlite3_prepare_v2(db, sql, -1, &rows, NULL) != SQLITE_OK ||
        sqlite3_bind_int64(rows, 1, (sqlite3_int64)time(NULL)) != SQLITE_OK ||
        sqlite3_bind_int64(rows, 2, limit) != SQLITE_OK ||
        (device && sqlite3_bind_value(rows, 3, device) != SQLITE_OK))
        goto error;
    status = emit(rows);
    goto done;
error:
    fprintf(stderr, "aranet4-read: %s\n", db ? sqlite3_errmsg(db) : "cannot open database");
done:
    sqlite3_finalize(rows);
    sqlite3_value_free(device);
    sqlite3_close(db);
    free(expanded);
    return status;
}
