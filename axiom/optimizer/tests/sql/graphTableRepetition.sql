-- setup_file: graph_setup.sql

-- define graph
GRAPH g AS (
  VERTEX TABLES (
    person KEY (id) LABEL Person PROPERTIES (id, name),
    city KEY (code) LABEL City PROPERTIES (code, name, upper(name) AS upper_name),
    company KEY (id) LABEL Company PROPERTIES (id, name),
    office KEY (company, city) LABEL Office PROPERTIES (city))
  EDGE TABLES (
    knows KEY (src, dst)
      SOURCE KEY (src) REFERENCES person (id)
      DESTINATION KEY (dst) REFERENCES person (id)
      LABEL Knows,
    person AS lives_in KEY (id)
      SOURCE KEY (id) REFERENCES person (id)
      DESTINATION KEY (city) REFERENCES city (code)
      LABEL LivesIn PROPERTIES (city),
    works_at KEY (person)
      SOURCE KEY (person) REFERENCES person (id)
      DESTINATION KEY (company) REFERENCES company (id)
      LABEL WorksAt,
    works_in KEY (person)
      SOURCE KEY (person) REFERENCES person (id)
      DESTINATION KEY (company, city) REFERENCES office (company, city)
      LABEL WorksIn))
-- end_define

-- define roads
GRAPH r AS (
  VERTEX TABLES (place KEY (id) LABEL Place PROPERTIES (id, name))
  EDGE TABLES (
    road KEY (src, dst)
      SOURCE KEY (src) REFERENCES place (id)
      DESTINATION KEY (dst) REFERENCES place (id)
      LABEL Road))
-- end_define

-- Who reaches whom in one or two Knows hops: one row per walk, so Carol
-- reaches Dave twice, directly and through Dave's edge to himself.
-- duckdb:
--   VALUES
--     ('Alice', 'Bob'),
--     ('Bob', 'Alice'),
--     ('Bob', 'Carol'),
--     ('Carol', 'Dave'),
--     ('Dave', 'Dave'),
--     ('Alice', 'Alice'),
--     ('Alice', 'Carol'),
--     ('Bob', 'Bob'),
--     ('Bob', 'Dave'),
--     ('Carol', 'Dave'),
--     ('Dave', 'Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) -[IS Knows]->{1,2} (b IS Person)
  COLUMNS (a.name AS a, b.name AS b))
----
-- Whom Alice reaches in two or three hops.
-- duckdb: VALUES ('Alice'), ('Carol'), ('Bob'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows]->{2,3} (b IS Person)
  COLUMNS (b.name AS b))
----
-- The match's WHERE reads a repeated pattern as an array of its values on the
-- walk's hops: whom Alice reaches in exactly two hops.
-- duckdb: VALUES ('Alice'), ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[k IS Knows]->{1,3} (b IS Person)
  WHERE cardinality(k.since) = 2
  COLUMNS (b.name AS b))
----
-- A walk of zero hops reads a repeated pattern as empty arrays.
-- duckdb: VALUES ('Alice')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[k IS Knows]->{0,0} (b IS Person)
  WHERE cardinality(k.since) = 0
  COLUMNS (b.name AS b))
----
-- A pattern repeated exactly once reads as a one-element array, in the
-- match's WHERE and in COLUMNS.
-- duckdb: VALUES ('Bob', 1, 2010)
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[k IS Knows]->{1,1} (b IS Person)
  WHERE cardinality(k.since) = 1
  COLUMNS (b.name AS b, cardinality(k.since) AS hops, k.since[1] AS since))
----
-- Whom Alice reaches in up to three hops over edges since 2010: each hop
-- satisfies the edge pattern's condition, so Dave's edge to himself is never
-- taken.
-- duckdb: VALUES ('Bob'), ('Alice'), ('Carol'), ('Bob'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    -[k IS Knows WHERE k.since >= 2010]->{1,3} (b IS Person)
  COLUMNS (b.name AS b))
----
-- Who gets back to themselves in one to three hops.
-- duckdb: VALUES ('Dave'), ('Alice'), ('Bob'), ('Dave'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) -[IS Knows]->{1,3} (a)
  COLUMNS (a.name AS a))
----
-- Whom Alice reaches in zero to two hops: a walk of zero hops ends where it
-- starts.
-- duckdb: VALUES ('Alice'), ('Bob'), ('Alice'), ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows]->{0,2} (b IS Person)
  COLUMNS (b.name AS b))
----
-- Whom Alice reaches in zero or one hop.
-- duckdb: VALUES ('Alice'), ('Bob')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows]->{0,1} (b IS Person)
  COLUMNS (b.name AS b))
----
-- A walk of zero hops matches only Alice's own row: company 1 shares her key
-- but is a different vertex.
-- duckdb: VALUES ('Alice'), ('Acme')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS WorksAt]->{0,1} (b)
  COLUMNS (b.name AS b))
----
-- Who gets back to themselves in zero to two hops: everyone in zero.
-- duckdb: VALUES ('Alice'), ('Bob'), ('Carol'), ('Dave'), ('Dave'), ('Alice'), ('Bob'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) -[IS Knows]->{0,2} (a)
  COLUMNS (a.name AS a))
----
-- A repetition of zero hops only.
-- duckdb: VALUES ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol') -[IS Knows]->{0,0} (b IS Person)
  COLUMNS (b.name AS b))
----
-- Who reaches Dave in one or two hops: a left-pointing repeated edge walks
-- from the vertex on its right.
-- duckdb: VALUES ('Carol'), ('Dave'), ('Bob'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (b IS Person WHERE b.name = 'Dave') <-[IS Knows]-{1,2} (a IS Person)
  COLUMNS (a.name AS a))
----
-- Whom Carol reaches in exactly two hops in either direction. Alice and Bob
-- know each other through two edges, and Dave's edge to himself counts once.
-- duckdb: VALUES ('Alice'), ('Alice'), ('Carol'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol') -[IS Knows]-{2,2} (b IS Person)
  COLUMNS (b.name AS b))
----
-- Who reaches Dave in one or two hops: the end has fewer rows than the start,
-- so the walk leaves from Dave and reads each hop backwards.
-- duckdb: VALUES ('Carol'), ('Dave'), ('Bob'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) -[IS Knows]->{1,2} (b IS Person WHERE b.name = 'Dave')
  COLUMNS (a.name AS a))
----
-- Whom people living in Rome reach in one or two hops: the walk leaves from a
-- vertex that also joins another edge.
-- duckdb: VALUES ('Bob', 'Alice'), ('Bob', 'Carol'), ('Bob', 'Bob'), ('Bob', 'Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (c IS City WHERE c.name = 'Rome') <-[IS LivesIn]- (a IS Person)
    -[IS Knows]->{1,2} (b IS Person)
  COLUMNS (a.name AS a, b.name AS b))
----
-- Whom Alice reaches in one or two hops over Knows or WorksAt edges. Company 1
-- and person 1 share a key, so the walk follows the table along with the key:
-- it stops at Acme rather than continuing along Alice's own edges.
-- duckdb: VALUES ('Bob'), ('Acme'), ('Alice'), ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows | WorksAt]->{1,2} (b)
  COLUMNS (b.name AS b))
----
-- Two repeated edges in one path: whom Alice reaches in one or two hops, then
-- in exactly two more.
-- duckdb: VALUES ('Bob'), ('Dave'), ('Alice'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice') -[IS Knows]->{1,2} (b IS Person)
    -[IS Knows]->{2,2} (c IS Person)
  COLUMNS (c.name AS c))
----
-- Whom Alice reaches in one to three hops, each to a person with a larger id:
-- a repeated subpath's condition reads both ends of each hop.
-- duckdb: VALUES ('Bob'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (y IS Person) WHERE x.id < y.id){1,3}
    (b IS Person)
  COLUMNS (b.name AS b))
----
-- Alice's colleagues and their colleagues: each repetition goes through a
-- company two people work at.
-- duckdb: VALUES ('Alice'), ('Carol'), ('Alice'), ('Carol'), ('Alice'), ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x) -[IS WorksAt]-> (IS Company) <-[IS WorksAt]- (y)){1,2} (b)
  COLUMNS (b.name AS b))
----
-- A repeated subpath matched zero times ends where it starts.
-- duckdb: VALUES ('Bob'), ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Bob')
    ((x) -[IS Knows]-> (y) WHERE x.id < y.id){0,2} (b)
  COLUMNS (b.name AS b))
----
-- A name inside a repeated subpath stands for one element per repetition, so
-- its properties are arrays: the people each walk from Alice passes through.
-- duckdb:
--   VALUES
--     ('Bob', ['Bob']),
--     ('Alice', ['Bob', 'Alice']),
--     ('Carol', ['Bob', 'Carol']),
--     ('Bob', ['Bob', 'Alice', 'Bob']),
--     ('Dave', ['Bob', 'Carol', 'Dave'])
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (m IS Person)){1,3} (b IS Person)
  COLUMNS (b.name AS b, m.name AS path))
----
-- Whom Alice reaches in one or two Knows hops, and through whom: an optional
-- subpath matched zero times leaves its names NULL.
-- duckdb: VALUES ('Bob', CAST(NULL AS VARCHAR)), ('Alice', 'Bob'), ('Carol', 'Bob')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (m IS Person))? (v IS Person)
    -[IS Knows]-> (b IS Person)
  COLUMNS (b.name AS reached, m.name AS via))
----
-- The optional subpath's condition limits only the match of one hop: Alice's
-- one Knows edge is from 2010.
-- duckdb: VALUES ('Bob', CAST(NULL AS VARCHAR))
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[k IS Knows]-> (m IS Person) WHERE k.since > 2012)?
    (v IS Person) -[IS Knows]-> (b IS Person)
  COLUMNS (b.name AS reached, m.name AS via))
----
-- A condition on an optional name outside the subpath keeps only the matches
-- of one hop, since the name is NULL in the others.
-- duckdb: VALUES ('Alice', 'Bob'), ('Carol', 'Bob')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (m IS Person))? (v IS Person)
    -[IS Knows]-> (b IS Person)
  WHERE m.name = 'Bob'
  COLUMNS (b.name AS reached, m.name AS via))
----
-- Dave knows himself, so both matches exist: zero hops and one.
-- duckdb: VALUES ('Dave', CAST(NULL AS VARCHAR)), ('Dave', 'Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Dave')
    ((x IS Person) -[IS Knows]-> (m IS Person))? (v IS Person)
    -[IS Knows]-> (b IS Person)
  COLUMNS (b.name AS reached, m.name AS via))
----
-- An optional subpath at the end of a path: Carol, and whom she knows.
-- duckdb: VALUES ('Carol'), ('Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol')
    ((x IS Person) -[IS Knows]-> (y IS Person))? (b IS Person)
  COLUMNS (b.name AS b))
----
-- An optional subpath that can never match still leaves the match that skips
-- it.
-- duckdb: VALUES ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol')
    ((x IS Person) -[IS Knows]-> (y IS Person) WHERE 1 = 0)? (b IS Person)
  COLUMNS (b.name AS b))
----
-- So does a repetition with a lower bound of zero.
-- duckdb: VALUES ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol')
    ((x IS Person) -[IS Knows]-> (y IS Person) WHERE 1 = 0){0,2} (b IS Person)
  COLUMNS (b.name AS b))
----
-- WorksAt edges reach companies, so an optional subpath that reaches a person
-- over one never matches, and the match that skips it remains.
-- duckdb: VALUES ('Carol', CAST(NULL AS VARCHAR))
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol')
    ((x IS Person) -[IS WorksAt]-> (m IS Person))? (b IS Person)
  COLUMNS (b.name AS b, m.name AS via))
----
-- So does a repetition with a lower bound of zero.
-- duckdb: VALUES ('Carol')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol')
    ((x IS Person) -[IS WorksAt]-> (m IS Person)){0,2} (b IS Person)
  COLUMNS (b.name AS b))
----
-- error: Optional graph subpath pattern that starts or ends with an edge pattern is not supported yet
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) (-[IS WorksAt]-> (c IS Company))?
  COLUMNS (a.name AS a))
----
-- error: Optional graph subpath pattern that holds a repetition or an optional subpath is not supported yet
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person)
    ((x IS Person) -[IS Knows]->{1,2} (y IS Person))? (b IS Person)
  COLUMNS (b.name AS b))
----
-- error: Repeated graph subpath pattern that holds a repetition or an optional subpath is not supported yet
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person)
    ((x IS Person) ((y IS Person) -[IS Knows]-> (z IS Person))? (w IS Person)){1,2}
    (b IS Person)
  COLUMNS (b.name AS b))
----
-- The company inside each repetition joins inside the WorksAt edges' rows, and
-- its name is still an array of one value per repetition.
-- duckdb:
--   VALUES
--     ('Alice', ['Acme']),
--     ('Carol', ['Acme']),
--     ('Alice', ['Acme', 'Acme']),
--     ('Carol', ['Acme', 'Acme']),
--     ('Alice', ['Acme', 'Acme']),
--     ('Carol', ['Acme', 'Acme'])
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Alice')
    ((x) -[IS WorksAt]-> (c IS Company) <-[IS WorksAt]- (y)){1,2} (b)
  COLUMNS (b.name AS b, c.name AS companies))
----
-- A repeated edge pattern's name stands for one edge per hop, so its
-- properties are arrays, and the path's length counts the hops.
-- duckdb:
--   VALUES
--     ('Bob', [2010], 1),
--     ('Alice', [2010, 2010], 2),
--     ('Carol', [2010, 2015], 2)
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH p = (a IS Person WHERE a.name = 'Alice') -[k IS Knows]->{1,2}
    (b IS Person)
  COLUMNS (b.name AS b, k.since AS since, path_length(p) AS n))
----
-- A walk of zero hops has empty arrays and a length of zero.
-- duckdb:
--   VALUES
--     ('Carol', CAST([] AS INTEGER[]), 0),
--     ('Dave', [2020], 1),
--     ('Dave', [2020, 2000], 2)
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH p = (a IS Person WHERE a.name = 'Carol') -[k IS Knows]->{0,2}
    (b IS Person)
  COLUMNS (b.name AS b, k.since AS since, path_length(p) AS n))
----
-- A repetition of exactly zero hops matches with empty arrays.
-- duckdb: VALUES ('Carol', CAST([] AS INTEGER[]))
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person WHERE a.name = 'Carol') -[k IS Knows]->{0,0} (b IS Person)
  COLUMNS (b.name AS b, k.since AS since))
----
-- The arrays list the hops from the walk's start to its end, whichever end
-- the walk is computed from.
-- duckdb:
--   VALUES
--     ('Carol', [2020]),
--     ('Dave', [2000]),
--     ('Bob', [2015, 2020]),
--     ('Carol', [2020, 2000]),
--     ('Dave', [2000, 2000])
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH (a IS Person) -[k IS Knows]->{1,2} (b IS Person WHERE b.name = 'Dave')
  COLUMNS (a.name AS a, k.since AS since))
----
-- Each hop of a repeated subpath adds the edges inside it to the path's
-- length.
-- duckdb:
--   VALUES ('Alice', 2), ('Carol', 2), ('Alice', 4), ('Carol', 4), ('Dave', 4)
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH p = (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (y IS Person) -[IS Knows]-> (z IS Person)){1,2}
    (b IS Person)
  COLUMNS (b.name AS b, path_length(p) AS n))
----
-- An optional subpath adds its edges to the path's length when it matches.
-- duckdb: VALUES ('Alice', 0), ('Bob', 1)
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH p = (a IS Person WHERE a.name = 'Alice')
    ((x IS Person) -[IS Knows]-> (m IS Person))? (b IS Person)
  COLUMNS (b.name AS b, path_length(p) AS n))
----
-- Every trail from A, with no upper bound on its length although the roads
-- form cycles: a trail crosses no road twice, so each ends. Through B or C
-- first, a trail reaches D, then A or E, then the other of B and C or E again
-- by its loop, then D again, then E and E's loop.
-- duckdb: VALUES (2, 1), (4, 2), (1, 3), (5, 3), (3, 4), (5, 4), (4, 5), (5, 6), (5, 7), (3, 1), (4, 2), (1, 3), (5, 3), (2, 4), (5, 4), (4, 5), (5, 6), (5, 7)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = TRAIL (a IS Place WHERE a.id = 1) -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Every acyclic path from A, including the one of no roads: no path returns
-- to A or takes E's loop.
-- duckdb: VALUES (1, 0), (2, 1), (3, 1), (4, 2), (4, 2), (5, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ACYCLIC (a IS Place WHERE a.id = 1) -[IS Road]->* (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Every simple path from A: the acyclic ones, and those that return to A
-- through B or C and end there.
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (4, 2), (5, 3), (5, 3), (1, 3), (1, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = SIMPLE (a IS Place WHERE a.id = 1) -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Every simple cycle: each place on the cycles through D has one per way
-- around, and E has its loop.
-- duckdb: VALUES (1, 3), (1, 3), (2, 3), (3, 3), (4, 3), (4, 3), (5, 1)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = SIMPLE (a IS Place) -[IS Road]->+ (a)
  COLUMNS (a.id AS a, path_length(p) AS n))
----
-- A trail's repetition crosses no road the rest of the trail crosses: after
-- the road from A to B, the trails from B do not take it again from A.
-- duckdb: VALUES (4, 2), (1, 3), (5, 3), (3, 4), (5, 4), (4, 5), (5, 6), (5, 7)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = TRAIL (a IS Place WHERE a.id = 1)
    -[IS Road]-> (b IS Place WHERE b.id = 2)
    -[IS Road]->+ (c IS Place)
  COLUMNS (c.id AS c, path_length(p) AS n))
----
-- An acyclic path's repetition visits no vertex the rest of the path does:
-- after A and B, the paths from B do not go on through A.
-- duckdb: VALUES (4, 2), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ACYCLIC (a IS Place WHERE a.id = 1)
    -[IS Road]-> (b IS Place WHERE b.id = 2)
    -[IS Road]->+ (c IS Place)
  COLUMNS (c.id AS c, path_length(p) AS n))
----
-- A trail's repeated subpath crosses no road the rest of the trail crosses:
-- after the road from D to A, no hop takes it again, so from A the trails
-- reach D twice and E by its loop.
-- duckdb: VALUES (4, 3), (4, 3), (5, 5), (5, 5)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = TRAIL (a IS Place WHERE a.id = 4)
    -[IS Road]-> (b IS Place WHERE b.id = 1)
    ((x IS Place) -[IS Road]-> (m IS Place) -[IS Road]-> (y IS Place))+
    (c IS Place)
  COLUMNS (c.id AS c, path_length(p) AS n))
----
-- A trail's repetition of at most one road does not take the road before it
-- again: after E's loop, only the walk of no roads remains.
-- duckdb: VALUES (5, 1)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = TRAIL (a IS Place WHERE a.id = 5)
    -[IS Road]-> (b IS Place)
    -[IS Road]->{0,1} (c IS Place)
  COLUMNS (c.id AS c, path_length(p) AS n))
----
-- A simple path's repetition may end at the path's first vertex, though it
-- passes through it nowhere else: from A, through B or C, back to A by D.
-- duckdb: VALUES (2, 3), (3, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = SIMPLE (a IS Place WHERE a.id = 1)
    -[IS Road]-> (b IS Place)
    -[IS Road]->+ (a)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Two repetitions of a trail cross no common road: from A to D, then around
-- back to D, each way to D pairs with the way around through the other of B
-- and C.
-- duckdb: VALUES (2, 3), (3, 2)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH TRAIL (a IS Place WHERE a.id = 1)
    -[s IS Road]->+ (b IS Place WHERE b.id = 4)
    -[t IS Road]->+ (c IS Place WHERE c.id = 4)
  COLUMNS (element_at(s.dst, 1) AS x, element_at(t.dst, 2) AS y))
----
-- Every shortest acyclic path from A: D and E each have two, through B and
-- through C, and no acyclic path returns to A.
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (4, 2), (5, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ALL SHORTEST ACYCLIC (a IS Place WHERE a.id = 1)
    -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- The shortest trail from A back to A along roads taken either way: around
-- through D, since going to B and back takes the same road twice.
-- duckdb: VALUES (3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST TRAIL (a IS Place WHERE a.id = 1)
    -[IS Road]-+ (b IS Place WHERE b.id = 1)
  COLUMNS (path_length(p) AS n))
----
-- The shortest trail from A to each place.
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (1, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST TRAIL (a IS Place WHERE a.id = 1)
    -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- An acyclic path of two-road hops from A: each reaches D through B or C, and
-- no hop from D goes on, since one would pass A again and the other E twice.
-- duckdb: VALUES (2, 4), (3, 4)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ACYCLIC (a IS Place WHERE a.id = 1)
    ((x IS Place) -[IS Road]-> (m IS Place) -[IS Road]-> (y IS Place))+
    (b IS Place)
  COLUMNS (element_at(m.id, 1) AS m, b.id AS b))
----
-- A trail of two-road hops from A crosses no road twice, inside a hop or
-- across hops: E's loop cannot make a hop by itself twice, and from D each
-- way back through A takes the road the trail has not crossed.
-- duckdb: VALUES (4, 2), (3, 4), (5, 4), (5, 6), (4, 2), (2, 4), (5, 4), (5, 6)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = TRAIL (a IS Place WHERE a.id = 1)
    ((x IS Place) -[IS Road]-> (m IS Place) -[IS Road]-> (y IS Place))+
    (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- An acyclic path with an optional subpath: from E, the road that loops back
-- to E repeats it, so only the path of no roads remains.
-- duckdb: VALUES (5, 0)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ACYCLIC (a IS Place WHERE a.id = 5)
    ((x IS Place) -[IS Road]-> (y IS Place))? (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Two repetitions of no roads each leave an acyclic path of one vertex: A,
-- which both ends of the path are. With roads, either would pass A twice.
-- duckdb: VALUES (1, 1)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH ACYCLIC (a IS Place WHERE a.id = 1)
    -[IS Road]->* (b IS Place)
    -[IS Road]->* (c IS Place WHERE c.id = 1)
  COLUMNS (b.id AS b, c.id AS c))
----
-- People and companies share key values, so the vertices an acyclic path
-- compares differ by table as well: Dave's walk passes Bob, whose key is
-- Globex's, and still reaches Globex.
-- duckdb: VALUES ('Carol', 'Acme'), ('Dave', 'Globex')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH ACYCLIC (a IS Person WHERE a.name = 'Alice')
    -[IS Knows]->+ (b IS Person)
    -[IS WorksAt]-> (c IS Company)
  COLUMNS (b.name AS b, c.name AS c))
----
-- Cities have keys of another type than people, so an acyclic path compares a
-- city with no person its walk visits: each person's walks start from where
-- they live, and Dave's city is not listed.
-- duckdb: VALUES ('Alice', 'Paris', 'Bob'), ('Alice', 'Paris', 'Carol'), ('Alice', 'Paris', 'Dave'), ('Bob', 'Rome', 'Alice'), ('Bob', 'Rome', 'Carol'), ('Bob', 'Rome', 'Dave'), ('Carol', 'Paris', 'Dave')
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH ACYCLIC (c IS City) <-[IS LivesIn]- (a IS Person)
    -[IS Knows]->+ (b IS Person)
  COLUMNS (a.name AS a, c.name AS c, b.name AS b))
----
-- error: Graph path mode over a repeated pattern whose vertices or edges have keys of different types is not supported yet
WITH ${graph}
SELECT * FROM GRAPH_TABLE (g
  MATCH TRAIL (a IS Person)
    ((x IS Person) -[IS Knows]-> (y IS Person) -[IS WorksAt]-> (z IS Company))+
    (b IS Company)
  COLUMNS (b.name AS b))
----
-- A recursive query whose step follows one or two hops from each iteration's
-- people.
-- duckdb: VALUES (1, 0, 1), (2, 1, 1), (1, 1, 1), (3, 1, 1), (1, 2, 2), (2, 2, 2), (3, 2, 2), (4, 2, 3)
WITH RECURSIVE ${graph}, r(id, d) AS (
  SELECT CAST(1 AS BIGINT), 0
  UNION ALL
  SELECT CAST(p.dst AS BIGINT), d + 1
  FROM r
  JOIN GRAPH_TABLE (g
    MATCH (a IS Person) -[IS Knows]->{1,2} (b IS Person)
    COLUMNS (a.id AS src, b.id AS dst)) p ON p.src = r.id
  WHERE d < 2
)
SELECT id, d, count(*) FROM r GROUP BY id, d
----
-- The shortest walk from A to each place it reaches, with no upper bound on
-- the walk's length although the roads form cycles: one walk per place.
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (1, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST (a IS Place WHERE a.id = 1) -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Every shortest walk from A: D, A and E each have two, through B and
-- through C.
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (4, 2), (1, 3), (1, 3), (5, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ALL SHORTEST (a IS Place WHERE a.id = 1) -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- Every shortest walk from A when the roads are too large to broadcast.
-- session: optimizer.broadcast_size_limit = 0B
-- duckdb: VALUES (2, 1), (3, 1), (4, 2), (4, 2), (1, 3), (1, 3), (5, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ALL SHORTEST (a IS Place WHERE a.id = 1) -[IS Road]->+ (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- The match's WHERE applies to the walks the selector keeps: the shortest walk
-- to B or C is one road, which it drops, rather than keep a longer one.
-- duckdb: VALUES (4, 2), (1, 3), (5, 3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST (a IS Place WHERE a.id = 1)
    -[t IS Road]->+ (b IS Place)
  WHERE cardinality(t.dst) > 1
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- The two shortest walks from A to B: the direct road, and one of the two
-- walks back around through D.
-- duckdb: VALUES (1), (4)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = SHORTEST 2 (a IS Place WHERE a.id = 1)
    -[IS Road]->+ (b IS Place WHERE b.id = 2)
  COLUMNS (path_length(p) AS n))
----
-- The walks from A to B of the two shortest lengths: the direct road, and
-- both walks back around through D.
-- duckdb: VALUES (1), (4), (4)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = SHORTEST 2 GROUPS (a IS Place WHERE a.id = 1)
    -[IS Road]->+ (b IS Place WHERE b.id = 2)
  COLUMNS (path_length(p) AS n))
----
-- Two of the walks from A to D, of any length.
-- duckdb: VALUES (4), (4)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH ANY 2 (a IS Place WHERE a.id = 1)
    -[IS Road]->* (b IS Place WHERE b.id = 4)
  COLUMNS (b.id AS b))
----
-- The shortest walk of at least two roads from A to each place: B and C are
-- one road away, so their walks go around through D.
-- duckdb: VALUES (4, 2), (1, 3), (5, 3), (2, 4), (3, 4)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST (a IS Place WHERE a.id = 1)
    -[IS Road]->{2,} (b IS Place)
  COLUMNS (b.id AS b, path_length(p) AS n))
----
-- A walk from a place whose name is NULL still stops: the shortest walk from
-- E around its own road.
-- duckdb: VALUES (CAST(NULL AS VARCHAR), 5, 1)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST (a IS Place WHERE a.id = 5) -[IS Road]->+ (b IS Place)
  COLUMNS (a.name AS a, b.id AS b, path_length(p) AS n))
----
-- The shortest walk from A to E through D, with a repetition before D and one
-- after it.
-- duckdb: VALUES (3)
WITH ${roads}
SELECT * FROM GRAPH_TABLE (r
  MATCH p = ANY SHORTEST (a IS Place WHERE a.id = 1)
    -[IS Road]->+ (x IS Place WHERE x.id = 4)
    -[IS Road]->+ (b IS Place WHERE b.id = 5)
  COLUMNS (path_length(p) AS n))
