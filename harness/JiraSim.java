// Jira-like workload against two Postgres endpoints (two pgs3 proxies, one per "AZ").
// Uses pgjdbc (the driver Jira ships) the same way Jira's entity engine does:
// DatabaseMetaData schema checks, SEQUENCE_VALUE_ITEM id banking, project counters,
// multi-table transactions, and OfBiz-style aliased SELECTs.
//
// Run: java -cp postgresql.jar JiraSim.java
// Env: URLS (comma-separated JDBC URLs), DB_USER, DB_PASS, THREADS (per URL), SECONDS,
//      PROJECTS, SETUP (1 = create schema)

import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class JiraSim {
    static String env(String k, String d) { String v = System.getenv(k); return v == null || v.isEmpty() ? d : v; }

    static final String[] DDL = {
        "CREATE TABLE public.jiraissue (ID NUMERIC(18,0) NOT NULL, pkey VARCHAR(255), issuenum NUMERIC(18,0), PROJECT NUMERIC(18,0), REPORTER VARCHAR(255), ASSIGNEE VARCHAR(255), CREATOR VARCHAR(255), issuetype VARCHAR(255), SUMMARY VARCHAR(255), DESCRIPTION TEXT, ENVIRONMENT TEXT, PRIORITY VARCHAR(255), RESOLUTION VARCHAR(255), issuestatus VARCHAR(255), CREATED TIMESTAMPTZ, UPDATED TIMESTAMPTZ, DUEDATE TIMESTAMPTZ, RESOLUTIONDATE TIMESTAMPTZ, VOTES NUMERIC(18,0), WATCHES NUMERIC(18,0), TIMEORIGINALESTIMATE NUMERIC(18,0), TIMEESTIMATE NUMERIC(18,0), TIMESPENT NUMERIC(18,0), WORKFLOW_ID NUMERIC(18,0), SECURITY NUMERIC(18,0), FIXFOR NUMERIC(18,0), COMPONENT NUMERIC(18,0), ARCHIVED CHAR(1), ARCHIVEDBY VARCHAR(255), ARCHIVEDDATE TIMESTAMPTZ, CONSTRAINT PK_jiraissue PRIMARY KEY (ID))",
        "CREATE UNIQUE INDEX issue_proj_num ON public.jiraissue (issuenum, PROJECT)",
        "CREATE INDEX issue_proj_status ON public.jiraissue (PROJECT, issuestatus)",
        "CREATE INDEX issue_created ON public.jiraissue (CREATED)",
        "CREATE INDEX issue_assignee ON public.jiraissue (ASSIGNEE)",
        "CREATE TABLE public.project (ID NUMERIC(18,0) NOT NULL, pname VARCHAR(255), URL VARCHAR(255), LEAD VARCHAR(255), DESCRIPTION TEXT, pkey VARCHAR(255), pcounter NUMERIC(18,0), ASSIGNEETYPE NUMERIC(18,0), AVATAR NUMERIC(18,0), ORIGINALKEY VARCHAR(255), PROJECTTYPE VARCHAR(255), CREATED TIMESTAMPTZ, CREATEDBY NUMERIC(18,0), UPDATED TIMESTAMPTZ, UPDATEDBY NUMERIC(18,0), CONSTRAINT PK_project PRIMARY KEY (ID))",
        "CREATE UNIQUE INDEX idx_project_key ON public.project (pkey)",
        "CREATE TABLE public.changegroup (ID NUMERIC(18,0) NOT NULL, issueid NUMERIC(18,0), AUTHOR VARCHAR(255), CREATED TIMESTAMPTZ, CONSTRAINT PK_changegroup PRIMARY KEY (ID))",
        "CREATE INDEX chggroup_issue_id ON public.changegroup (issueid, ID)",
        "CREATE TABLE public.changeitem (ID NUMERIC(18,0) NOT NULL, groupid NUMERIC(18,0), FIELDTYPE VARCHAR(255), FIELD VARCHAR(255), OLDVALUE TEXT, OLDSTRING TEXT, NEWVALUE TEXT, NEWSTRING TEXT, CONSTRAINT PK_changeitem PRIMARY KEY (ID))",
        "CREATE INDEX chgitem_group_field ON public.changeitem (groupid, FIELD)",
        "CREATE TABLE public.jiraaction (ID NUMERIC(18,0) NOT NULL, issueid NUMERIC(18,0), AUTHOR VARCHAR(255), actiontype VARCHAR(255), actionlevel VARCHAR(255), rolelevel NUMERIC(18,0), actionbody TEXT, CREATED TIMESTAMPTZ, UPDATEAUTHOR VARCHAR(255), UPDATED TIMESTAMPTZ, actionnum NUMERIC(18,0), CONSTRAINT PK_jiraaction PRIMARY KEY (ID))",
        "CREATE INDEX action_issue ON public.jiraaction (issueid)",
        "CREATE TABLE public.SEQUENCE_VALUE_ITEM (SEQ_NAME VARCHAR(60) NOT NULL, SEQ_ID NUMERIC(18,0), CONSTRAINT PK_SEQUENCE_VALUE_ITEM PRIMARY KEY (SEQ_NAME))",
        "CREATE TABLE public.cwd_application_attribute (application_id NUMERIC(18,0) NOT NULL, attribute_name VARCHAR(255) NOT NULL, attribute_value TEXT, CONSTRAINT PK_cwd_application_attribute PRIMARY KEY (application_id, attribute_name))",
        "CREATE TABLE public.\"AO_TEST_EVENT\" (\"ID\" BIGSERIAL NOT NULL, \"NAME\" VARCHAR(255) NOT NULL, \"CREATED\" BIGINT DEFAULT 0 NOT NULL, PRIMARY KEY(\"ID\"))",
    };
    static final String[] ENTITIES = {"Issue", "ChangeGroup", "ChangeItem", "Action"};

    // ---- metrics
    static final Map<String, Queue<Long>> lat = new ConcurrentHashMap<>();
    static final Map<String, AtomicLong> counts = new ConcurrentHashMap<>();
    static void rec(String op, long startNs) { lat.computeIfAbsent(op, k -> new ConcurrentLinkedQueue<>()).add(System.nanoTime() - startNs); }
    static void inc(String k) { counts.computeIfAbsent(k, x -> new AtomicLong()).incrementAndGet(); }

    // ---- ground truth recorded by clients after successful commits
    static final Set<Long> allocatedIds = ConcurrentHashMap.newKeySet();
    static final AtomicLong dupIds = new AtomicLong();
    static final Map<Long, Set<Long>> issuenums = new ConcurrentHashMap<>(); // project -> issuenums
    static final List<Long> issueIds = Collections.synchronizedList(new ArrayList<>());
    static final AtomicLong comments = new AtomicLong(), changegroups = new AtomicLong(), changeitems = new AtomicLong(), aoRows = new AtomicLong();
    /** Writes whose connection died mid-commit: the client can't know if they landed. */
    static final AtomicLong inDoubt = new AtomicLong();

    static Connection connect(String url) throws SQLException {
        return DriverManager.getConnection(url, env("DB_USER", "jira"), env("DB_PASS", "devpass"));
    }

    /** Jira's OfBiz SequenceUtil: reserve a bank of 100 ids per entity, in its own transaction. */
    static class IdBank {
        final Map<String, long[]> banks = new HashMap<>();
        long next(Connection c, String entity) throws SQLException {
            long[] b = banks.get(entity);
            if (b == null || b[0] >= b[1]) {
                long start = reserve(c, entity);
                b = new long[]{start, start + 100};
                banks.put(entity, b);
                for (long i = start; i < start + 100; i++) if (!allocatedIds.add(entity.hashCode() * 1_000_000_000L + i)) dupIds.incrementAndGet();
            }
            return b[0]++;
        }
        long reserve(Connection c, String entity) throws SQLException {
            for (int attempt = 1; ; attempt++) {
                long t0 = System.nanoTime();
                try {
                    c.setAutoCommit(false);
                    long cur;
                    try (PreparedStatement ps = c.prepareStatement("SELECT SEQ_ID FROM public.SEQUENCE_VALUE_ITEM WHERE SEQ_NAME=? FOR UPDATE")) {
                        ps.setString(1, entity);
                        try (ResultSet rs = ps.executeQuery()) { rs.next(); cur = rs.getLong(1); }
                    }
                    try (PreparedStatement ps = c.prepareStatement("UPDATE public.SEQUENCE_VALUE_ITEM SET SEQ_ID=SEQ_ID+100 WHERE SEQ_NAME=?")) {
                        ps.setString(1, entity); ps.executeUpdate();
                    }
                    c.commit();
                    rec("seq_reserve", t0);
                    return cur;
                } catch (SQLException e) {
                    c.rollback();
                    if ("40001".equals(e.getSQLState()) && attempt < 100) { inc("retry_seq_reserve"); continue; }
                    throw e;
                } finally { c.setAutoCommit(true); }
            }
        }
    }

    static void setup(String url, int projects) throws Exception {
        try (Connection c = connect(url); Statement s = c.createStatement()) {
            for (String d : DDL) s.execute(d);
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.SEQUENCE_VALUE_ITEM (SEQ_NAME, SEQ_ID) VALUES (?,?)")) {
                for (String e : ENTITIES) { ps.setString(1, e); ps.setLong(2, 10000); ps.executeUpdate(); }
            }
            try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.project (ID, pname, pkey, pcounter, LEAD, CREATED) VALUES (?,?,?,?,?,?)")) {
                for (int p = 1; p <= projects; p++) {
                    ps.setLong(1, p); ps.setString(2, "Project " + p); ps.setString(3, "P" + p); ps.setLong(4, 0);
                    ps.setString(5, "admin"); ps.setTimestamp(6, new Timestamp(System.currentTimeMillis())); ps.executeUpdate();
                }
            }
        }
        System.out.println("setup: schema + " + projects + " projects created via " + url);
    }

    /** What OfBiz DatabaseUtil.checkDb does on startup. */
    static void metadataCheck(String url) throws Exception {
        long t0 = System.nanoTime();
        try (Connection c = connect(url)) {
            DatabaseMetaData md = c.getMetaData();
            System.out.println("metadata: " + md.getDatabaseProductName() + " " + md.getDatabaseProductVersion() + ", driver " + md.getDriverVersion());
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = md.getTables(null, "public", null, new String[]{"TABLE", "VIEW", "ALIAS", "SYNONYM"})) {
                while (rs.next()) tables.add(rs.getString("TABLE_NAME"));
            }
            int cols = 0, pks = 0, idx = 0;
            Map<String, String> jiraissueTypes = new TreeMap<>();
            try (ResultSet rs = md.getColumns(null, "public", null, null)) {
                while (rs.next()) {
                    cols++;
                    if (rs.getString("TABLE_NAME").equals("jiraissue"))
                        jiraissueTypes.put(rs.getString("COLUMN_NAME"), rs.getString("TYPE_NAME") + "(" + rs.getInt("COLUMN_SIZE") + "," + rs.getInt("DECIMAL_DIGITS") + ") null=" + rs.getString("IS_NULLABLE"));
                }
            }
            for (String t : tables) {
                try (ResultSet rs = md.getPrimaryKeys(null, "public", t)) { while (rs.next()) pks++; }
                try (ResultSet rs = md.getIndexInfo(null, "public", t, false, true)) { while (rs.next()) idx++; }
                try (ResultSet rs = md.getImportedKeys(null, "public", t)) { while (rs.next()) { } }
            }
            System.out.printf("metadata: %d tables %s, %d columns, %d pk columns, %d index columns (%.0f ms)%n", tables.size(), tables, cols, pks, idx, (System.nanoTime() - t0) / 1e6);
            System.out.println("metadata: jiraissue.id=" + jiraissueTypes.get("id") + " created=" + jiraissueTypes.get("created") + " summary=" + jiraissueTypes.get("summary"));
        }
    }

    static void createIssue(Connection c, IdBank bank, Random r, int projects, String author) throws SQLException {
        long issueId = bank.next(c, "Issue"), cgId = bank.next(c, "ChangeGroup"), ciId = bank.next(c, "ChangeItem");
        long project = 1 + r.nextInt(projects);
        for (int attempt = 1; ; attempt++) {
            long t0 = System.nanoTime();
            try {
                c.setAutoCommit(false);
                long counter;
                try (PreparedStatement ps = c.prepareStatement("SELECT PROJECT.pcounter FROM public.project PROJECT WHERE PROJECT.ID=? FOR UPDATE")) {
                    ps.setLong(1, project);
                    try (ResultSet rs = ps.executeQuery()) { rs.next(); counter = rs.getLong(1) + 1; }
                }
                try (PreparedStatement ps = c.prepareStatement("UPDATE public.project SET pcounter=? WHERE ID=?")) {
                    ps.setLong(1, counter); ps.setLong(2, project); ps.executeUpdate();
                }
                Timestamp now = new Timestamp(System.currentTimeMillis());
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.jiraissue (ID, pkey, issuenum, PROJECT, REPORTER, ASSIGNEE, CREATOR, issuetype, SUMMARY, DESCRIPTION, PRIORITY, issuestatus, CREATED, UPDATED, VOTES, WATCHES, WORKFLOW_ID) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")) {
                    ps.setLong(1, issueId); ps.setString(2, null); ps.setLong(3, counter); ps.setLong(4, project);
                    ps.setString(5, author); ps.setString(6, author); ps.setString(7, author); ps.setString(8, "10001");
                    ps.setString(9, "Issue " + counter + " in P" + project); ps.setString(10, "Description with 'quotes' and unicode \u2713 for " + issueId);
                    ps.setString(11, "3"); ps.setString(12, "1"); ps.setTimestamp(13, now); ps.setTimestamp(14, now);
                    ps.setLong(15, 0); ps.setLong(16, 1); ps.setLong(17, issueId); ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.changegroup (ID, issueid, AUTHOR, CREATED) VALUES (?,?,?,?)")) {
                    ps.setLong(1, cgId); ps.setLong(2, issueId); ps.setString(3, author); ps.setTimestamp(4, now); ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.changeitem (ID, groupid, FIELDTYPE, FIELD, OLDVALUE, OLDSTRING, NEWVALUE, NEWSTRING) VALUES (?,?,?,?,?,?,?,?)")) {
                    ps.setLong(1, ciId); ps.setLong(2, cgId); ps.setString(3, "jira"); ps.setString(4, "status");
                    ps.setString(5, null); ps.setString(6, null); ps.setString(7, "1"); ps.setString(8, "Open"); ps.executeUpdate();
                }
                c.commit();
                rec("create_issue_tx", t0);
                issuenums.computeIfAbsent(project, k -> ConcurrentHashMap.newKeySet()).add(counter);
                issueIds.add(issueId);
                changegroups.incrementAndGet(); changeitems.incrementAndGet();
                return;
            } catch (SQLException e) {
                c.rollback();
                if ("40001".equals(e.getSQLState()) && attempt < 200) { inc("retry_create_issue"); continue; }
                throw e;
            } finally { c.setAutoCommit(true); }
        }
    }

    static void updateIssue(Connection c, IdBank bank, long issueId, String author) throws SQLException {
        long cgId = bank.next(c, "ChangeGroup"), ciId = bank.next(c, "ChangeItem");
        for (int attempt = 1; ; attempt++) {
            long t0 = System.nanoTime();
            try {
                c.setAutoCommit(false);
                String old;
                try (PreparedStatement ps = c.prepareStatement("SELECT ISSUE.SUMMARY, ISSUE.issuestatus FROM public.jiraissue ISSUE WHERE ISSUE.ID=?")) {
                    ps.setLong(1, issueId);
                    try (ResultSet rs = ps.executeQuery()) { if (!rs.next()) { c.rollback(); return; } old = rs.getString(1); }
                }
                Timestamp now = new Timestamp(System.currentTimeMillis());
                try (PreparedStatement ps = c.prepareStatement("UPDATE public.jiraissue SET SUMMARY=?, UPDATED=?, issuestatus=? WHERE ID=?")) {
                    ps.setString(1, old.replaceAll(" \\(edited \\d+\\)$", "") + " (edited " + attempt + ")"); ps.setTimestamp(2, now); ps.setString(3, "3"); ps.setLong(4, issueId); ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.changegroup (ID, issueid, AUTHOR, CREATED) VALUES (?,?,?,?)")) {
                    ps.setLong(1, cgId); ps.setLong(2, issueId); ps.setString(3, author); ps.setTimestamp(4, now); ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.changeitem (ID, groupid, FIELDTYPE, FIELD, OLDVALUE, OLDSTRING, NEWVALUE, NEWSTRING) VALUES (?,?,?,?,?,?,?,?)")) {
                    ps.setLong(1, ciId); ps.setLong(2, cgId); ps.setString(3, "jira"); ps.setString(4, "summary");
                    ps.setString(5, null); ps.setString(6, old); ps.setString(7, null); ps.setString(8, "edited"); ps.executeUpdate();
                }
                c.commit();
                rec("update_issue_tx", t0);
                changegroups.incrementAndGet(); changeitems.incrementAndGet();
                return;
            } catch (SQLException e) {
                c.rollback();
                if ("40001".equals(e.getSQLState()) && attempt < 200) { inc("retry_update_issue"); continue; }
                throw e;
            } finally { c.setAutoCommit(true); }
        }
    }

    static void addComment(Connection c, IdBank bank, long issueId, String author) throws SQLException {
        long id = bank.next(c, "Action");
        long t0 = System.nanoTime();
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.jiraaction (ID, issueid, AUTHOR, actiontype, actionbody, CREATED, UPDATEAUTHOR, UPDATED) VALUES (?,?,?,?,?,?,?,?)")) {
            Timestamp now = new Timestamp(System.currentTimeMillis());
            ps.setLong(1, id); ps.setLong(2, issueId); ps.setString(3, author); ps.setString(4, "comment");
            ps.setString(5, "Comment on " + issueId); ps.setTimestamp(6, now); ps.setString(7, author); ps.setTimestamp(8, now);
            ps.executeUpdate();
        }
        rec("add_comment", t0);
        comments.incrementAndGet();
    }

    static void aoInsert(Connection c, String author) throws SQLException {
        long t0 = System.nanoTime();
        long id;
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT NEXTVAL('public.\"AO_TEST_EVENT_ID_seq\"')")) { rs.next(); id = rs.getLong(1); }
        try (PreparedStatement ps = c.prepareStatement("INSERT INTO public.\"AO_TEST_EVENT\" (\"NAME\",\"CREATED\",\"ID\") VALUES (?,?,?)")) {
            ps.setString(1, author); ps.setLong(2, System.currentTimeMillis()); ps.setLong(3, id); ps.executeUpdate();
        }
        rec("ao_nextval_insert", t0);
        aoRows.incrementAndGet();
    }

    static void reads(Connection c, Random r, int projects) throws SQLException {
        long issueId;
        synchronized (issueIds) { if (issueIds.isEmpty()) return; issueId = issueIds.get(r.nextInt(issueIds.size())); }
        long t0 = System.nanoTime();
        try (PreparedStatement ps = c.prepareStatement("SELECT ISSUE.ID, ISSUE.pkey, ISSUE.issuenum, ISSUE.PROJECT, ISSUE.SUMMARY, ISSUE.CREATED, ISSUE.UPDATED FROM public.jiraissue ISSUE WHERE ISSUE.ID=?")) {
            ps.setLong(1, issueId);
            try (ResultSet rs = ps.executeQuery()) { if (rs.next()) { rs.getTimestamp("CREATED"); rs.getBigDecimal("issuenum"); } }
        }
        rec("read_issue_by_id", t0);
        t0 = System.nanoTime();
        try (PreparedStatement ps = c.prepareStatement("SELECT ISSUE.ID, ISSUE.SUMMARY, ISSUE.CREATED FROM public.jiraissue ISSUE WHERE ISSUE.PROJECT=? AND ISSUE.issuestatus=? ORDER BY ISSUE.CREATED DESC LIMIT 50")) {
            ps.setLong(1, 1 + r.nextInt(projects)); ps.setString(2, "1");
            try (ResultSet rs = ps.executeQuery()) { while (rs.next()) rs.getString(2); }
        }
        rec("search_project_open_50", t0);
        t0 = System.nanoTime();
        try (PreparedStatement ps = c.prepareStatement("SELECT A.ID, A.actionbody, I.pkey FROM public.jiraaction A INNER JOIN public.jiraissue I ON A.issueid = I.ID WHERE A.issueid=? ORDER BY A.CREATED")) {
            ps.setLong(1, issueId);
            try (ResultSet rs = ps.executeQuery()) { while (rs.next()) rs.getString(2); }
        }
        rec("comments_join", t0);
    }

    static void worker(String url, int idx, long deadline, int projects, Map<String, AtomicLong> errs) {
        Random r = new Random(idx * 7919L);
        String author = "user" + idx;
        IdBank bank = new IdBank();
        try (Connection c = connect(url)) {
            while (System.currentTimeMillis() < deadline) {
                int p = r.nextInt(100);
                try {
                    if (p < 25) createIssue(c, bank, r, projects, author);
                    else if (p < 35) updateIssue(c, bank, pickIssue(r), author);
                    else if (p < 50) { long i = pickIssue(r); if (i > 0) addComment(c, bank, i, author); }
                    else if (p < 55) aoInsert(c, author);
                    else reads(c, r, projects);
                } catch (SQLException e) {
                    String st = String.valueOf(e.getSQLState());
                    if (st.startsWith("08")) { inDoubt.incrementAndGet(); errs.computeIfAbsent("08xxx connection lost (in-doubt)", k -> new AtomicLong()).incrementAndGet(); return; }
                    errs.computeIfAbsent(st + " " + String.valueOf(e.getMessage()).split("\n")[0], k -> new AtomicLong()).incrementAndGet();
                    try { if (!c.getAutoCommit()) c.rollback(); c.setAutoCommit(true); } catch (SQLException ignore) { }
                }
            }
        } catch (SQLException e) {
            errs.computeIfAbsent("connect " + e.getMessage(), k -> new AtomicLong()).incrementAndGet();
        }
    }

    static long pickIssue(Random r) { synchronized (issueIds) { return issueIds.isEmpty() ? -1 : issueIds.get(r.nextInt(issueIds.size())); } }

    static long q1(Connection c, String sql) throws SQLException {
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery(sql)) { rs.next(); return rs.getLong(1); }
    }

    static String fingerprint(Connection c) throws SQLException {
        StringBuilder sb = new StringBuilder();
        try (Statement s = c.createStatement(); ResultSet rs = s.executeQuery("SELECT ID, issuenum, PROJECT, SUMMARY, UPDATED FROM public.jiraissue ORDER BY ID")) {
            while (rs.next()) sb.append(rs.getLong(1)).append('|').append(rs.getLong(2)).append('|').append(rs.getLong(3)).append('|').append(rs.getString(4)).append('|').append(rs.getTimestamp(5)).append('\n');
        }
        return Integer.toHexString(sb.toString().hashCode()) + " (" + sb.length() + " bytes)";
    }

    static boolean verify(List<String> urls, int projects) throws Exception {
        boolean ok = true;
        long expectedIssues = issuenums.values().stream().mapToLong(Set::size).sum();
        System.out.println("\n== verification (client-side ground truth vs each proxy)");
        System.out.println("duplicate ids handed out by SEQUENCE_VALUE_ITEM banking: " + dupIds.get() + (dupIds.get() == 0 ? "  OK" : "  FAIL"));
        ok &= dupIds.get() == 0;
        for (String url : urls) {
            try (Connection c = connect(url)) {
                long issues = q1(c, "SELECT COUNT(*) FROM public.jiraissue");
                long acts = q1(c, "SELECT COUNT(*) FROM public.jiraaction");
                long cgs = q1(c, "SELECT COUNT(*) FROM public.changegroup");
                long cis = q1(c, "SELECT COUNT(*) FROM public.changeitem");
                long ao = q1(c, "SELECT COUNT(*) FROM public.\"AO_TEST_EVENT\"");
                long d = inDoubt.get();
                java.util.function.BiPredicate<Long, Long> within = (db, cl) -> db >= cl && db <= cl + d;
                boolean b = within.test(issues, expectedIssues) && within.test(acts, comments.get()) && within.test(cgs, changegroups.get()) && within.test(cis, changeitems.get()) && within.test(ao, aoRows.get());
                System.out.printf("%s: issues %d/%d comments %d/%d changegroups %d/%d changeitems %d/%d ao %d/%d (in-doubt %d)  %s%n", url, issues, expectedIssues, acts, comments.get(), cgs, changegroups.get(), cis, changeitems.get(), ao, aoRows.get(), d, b ? "OK" : "FAIL");
                ok &= b;
                int bad = 0;
                for (int p = 1; p <= projects; p++) {
                    long pc = q1(c, "SELECT pcounter FROM public.project WHERE ID=" + p);
                    long n = q1(c, "SELECT COUNT(*) FROM public.jiraissue WHERE PROJECT=" + p);
                    long mx = n == 0 ? 0 : q1(c, "SELECT MAX(issuenum) FROM public.jiraissue WHERE PROJECT=" + p);
                    Set<Long> nums = issuenums.getOrDefault((long) p, Set.of());
                    boolean contiguous = nums.size() <= n && nums.size() + inDoubt.get() >= n && nums.stream().allMatch(x -> x >= 1 && x <= n);
                    if (pc != n || mx != n || !contiguous) { bad++; System.out.printf("  project %d: pcounter=%d count=%d max(issuenum)=%d client=%d FAIL%n", p, pc, n, mx, nums.size()); }
                }
                System.out.println("  per-project counters (pcounter == count == max issuenum, issuenums 1..n with no gaps/dups): " + (bad == 0 ? "OK" : bad + " projects FAIL"));
                ok &= bad == 0;
                System.out.println("  fingerprint of all issues: " + fingerprint(c));
            }
        }
        return ok;
    }

    static void printStats(List<String> urls) throws SQLException {
        for (String url : urls) {
            try (Connection c = connect(url); Statement s = c.createStatement(); ResultSet rs = s.executeQuery("show pgs3_stats")) {
                StringBuilder sb = new StringBuilder();
                while (rs.next()) sb.append(rs.getString(1)).append('=').append(rs.getString(2)).append(' ');
                System.out.println("proxy stats " + url.replaceAll(".*//", "") + ": " + sb);
            } catch (SQLException e) { /* not a pgs3 endpoint */ }
        }
    }

    static long pct(List<Long> v, double p) { return v.isEmpty() ? 0 : v.get(Math.min(v.size() - 1, (int) Math.floor(p * v.size()))); }

    public static void main(String[] a) throws Exception {
        List<String> urls = Arrays.asList(env("URLS", "jdbc:postgresql://host.docker.internal:5433/jira,jdbc:postgresql://host.docker.internal:5434/jira").split(","));
        int threads = Integer.parseInt(env("THREADS", "4")), seconds = Integer.parseInt(env("SECONDS", "30")), projects = Integer.parseInt(env("PROJECTS", "5"));
        if (env("SETUP", "1").equals("1")) setup(urls.get(0), projects);
        metadataCheck(urls.get(urls.size() - 1));

        Map<String, AtomicLong> errs = new ConcurrentHashMap<>();
        ExecutorService ex = Executors.newFixedThreadPool(threads * urls.size());
        long start = System.currentTimeMillis(), deadline = start + seconds * 1000L;
        int n = 0;
        for (String url : urls) for (int t = 0; t < threads; t++) { final int idx = n++; ex.submit(() -> worker(url, idx, deadline, projects, errs)); }
        ex.shutdown();
        ex.awaitTermination(seconds + 600, TimeUnit.SECONDS);
        double secs = (System.currentTimeMillis() - start) / 1000.0;

        System.out.printf("%n== workload: %d endpoints x %d threads for %.1fs%n", urls.size(), threads, secs);
        System.out.printf("%-24s %8s %8s %8s %8s %8s %8s%n", "operation", "count", "ops/s", "p50 ms", "p95 ms", "p99 ms", "max ms");
        for (String op : new TreeSet<>(lat.keySet())) {
            List<Long> v = new ArrayList<>(lat.get(op)); Collections.sort(v);
            System.out.printf("%-24s %8d %8.1f %8.1f %8.1f %8.1f %8.1f%n", op, v.size(), v.size() / secs, pct(v, .5) / 1e6, pct(v, .95) / 1e6, pct(v, .99) / 1e6, v.get(v.size() - 1) / 1e6);
        }
        System.out.println("client retries after 40001 (serialization failure): " + counts);
        System.out.println("errors: " + (errs.isEmpty() ? "none" : errs));
        printStats(urls);
        boolean ok = verify(urls, projects) && errs.keySet().stream().allMatch(k -> k.startsWith("08xxx"));
        System.out.println(ok ? "\nRESULT: PASS" : "\nRESULT: FAIL");
        System.exit(ok ? 0 : 1);
    }
}
