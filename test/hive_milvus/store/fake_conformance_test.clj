(ns hive-milvus.store.fake-conformance-test
  "Every hive-spi memory conformance case the in-memory fake client can
   honour, run against a real MilvusMemoryStore over that fake
   (`hive-milvus.fake-milvus`): no live Milvus, no redefined vars, so it runs
   in the normal `--skip-meta :live` CI job.

   `fake-cases` are run and must pass. `fake-gaps` names each remaining case
   and its fake limitation or store defect; those run against a live Milvus in
   `hive-milvus.memory-conformance-test`. Every id in
   `hive-spi.memory.conformance/case-ids` must sit in exactly one of the two,
   so a hive-spi bump that adds a case fails here until it is classified."
  (:require [clojure.set :as set]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [hive-milvus.fake-milvus :as fake]
            [hive-milvus.store :as store]
            [hive-milvus.store.schema :as schema]
            [hive-milvus.test-isolation :as iso]
            [hive-spi.memory.conformance :as conformance]
            [milvus-clj.client :as client]))

(def fake-cases
  "Case ids that pass over the fake client."
  #{:connected-is-boolean :health-check-shape :store-status-shape
    :add-returns-id :add-generates-id :add-get-roundtrip :get-unknown-is-nil
    :update-merges :write-returns-honour-contract :update-unknown-is-absent
    :delete-unknown-is-true :delete-then-get-is-nil :delete-unknown-does-not-throw
    :add-delete-count-invariant
    :query-by-type :query-by-project-id :query-by-project-ids
    :query-tags-and :query-exclude-tags :query-excludes-expired-by-default
    :query-limit :query-order-by-desc :query-order-by-asc
    :entries-expiring-soon :find-duplicate-hit :find-duplicate-miss :page
    :supports-semantic-search-is-boolean :search-similar-contract
    :search-similar-blank-query :search-similar-honours-limit
    :search-similar-honours-filters :search-similar-skips-deleted
    :analytics :metadata-write :batch :routing :liveness})

(def fake-gaps
  "Case id -> the fake limitation or store defect still blocking it.
   Store defects must not be hidden by making the fake invent domain data."
  {:query-output-fields               "store record->entry restores :content even when it was not projected"
   :cleanup-expired                   "store returns a number, not the required {:count :deleted-ids} map"
   :staleness                         "store ignores :staleness-alpha/:staleness-beta and does not persist them"
   :embed-text                        "no vector search"
   :search-similar-empty-store        "no vector search: the read fails instead of answering []"
   :count                             "no count(*) aggregation"
   :scan                              "no count(*) aggregation"
   :reset-empties                     "reset drops the collection and the fake does not recreate it"
   :batch-delete                      "the store does not offer the batch-delete role"
   :temporal                          "the store does not offer the temporal role"
   :disconnect-then-connect           "needs a :connect-config naming a reachable server"
   :search-similar-degraded-reason    "opt-in case, not opted in"
   :seal-ready                        "opt-in case, not opted in"})

(def ^:private restore (atom nil))

(use-fixtures :once
  (fn [f]
    (reset! restore (fake/install!))
    (try (f) (finally (@restore)))))

(use-fixtures :each iso/isolate-resilience)

(defn- fake-store
  "A MilvusMemoryStore over a fresh in-memory client."
  []
  (@restore)
  (reset! restore (fake/install!))
  (store/create-store {:collection-name fake/collection}))

(defn- scalar-rows
  "Exercise the fake client directly, without the store swallowing failures."
  [records opts]
  (let [c (fake/fake-client)]
    (client/-create-collection c fake/collection {})
    (client/-upsert c fake/collection records {})
    (client/-query-scalar c fake/collection opts)))

(deftest fake-keeps-quoted-operators-literal-and-rejects-unknown-syntax
  (let [id "a\"\\ and (or)"
        row {:id id :type "note" :tags "[\"a.b\"]" :content_hash "abc123"
             :created "2026-03-01" :updated "2026-04-01"}]
    (is (= [row] (scalar-rows [row] {:filter "id == \"a\\\"\\\\ and (or)\""})))
    (is (= [row] (scalar-rows [row] {:filter "tags like \"%a.b%\""})))
    (is (= [] (scalar-rows [row] {:filter "tags like \"%axb%\""})))
    (is (= [row] (scalar-rows [row] {:filter "tags like \"%a_b%\""})))
    (is (= [row] (scalar-rows [row]
                             {:filter (schema/build-filter-expr
                                       {:content-hash-prefix "abc" :created-after "2026-02-01"
                                        :updated-after "2026-03-01" :include-expired? true})})))
    (is (= [] (scalar-rows [row] {:filter "content_hash == \"other\""})))
    (doseq [filt ["type == \"note\" garbage" "type == \"note\" and"
                  "(id != \"\"" "unknown == \"x\"" "type ~= \"note\""
                  "project_id in [\"p1\",]" "type == \"unterminated"
                  "()" "not" "type == \"note\")" "limit > 1"]]
      (is (thrown? clojure.lang.ExceptionInfo (scalar-rows [] {:filter filt})) filt))))

(deftest fake-orders-filters-then-limits-and-projects
  (let [rows (mapv #(hash-map :id % :type "note" :content "body")
                   ["z" "d" "b" "a" "c" "h" "e" "g" "f" "i"])]
    (doseq [filt [nil "" " \n\t" "id != \"\""]]
      (is (= ["a" "b" "c"]
             (mapv :id (scalar-rows rows {:filter filt :limit 3})))))
    (is (= [{:id "d" :type "note"} {:id "e" :type "note"}]
           (scalar-rows rows {:filter "(id != \"\") and id > \"c\""
                              :limit 2 :output-fields ["type"]})))
    (is (= ["a" "b"]
           (mapv :id (scalar-rows rows {:filter "id >= \"a\" and id <= \"b\""}))))
    (is (= [] (scalar-rows rows {:filter "id == \"missing\""})))))

(deftest fake-evaluates-the-emitted-scalar-filters
  (let [rows [{:id "z" :type "note" :project_id "p1" :tags "[\"a\",\"b\"]" :expires ""}
              {:id "b" :type "note" :project_id "p2" :tags "[\"a\"]" :expires "2999-01-01"}
              {:id "c" :type "convention" :project_id "p1" :tags "[\"a\"]" :expires ""}
              {:id "d" :type "note" :project_id "p3" :tags "[\"a\"]" :expires ""}
              {:id "a" :type "note" :project_id "p1" :tags "[\"a\"]" :expires "2000-01-01"}]
        filtered-ids (fn [expr] (mapv :id (scalar-rows rows {:filter expr})))
        ids (fn [opts] (filtered-ids (schema/build-filter-expr opts)))]
    (is (= ["b" "d" "z"] (ids {:type :note})))
    (is (= ["c" "z"] (ids {:project-id "p1"})))
    (is (= ["b" "c" "z"] (ids {:project-ids ["p1" "p2"]})))
    (is (= ["b"] (ids {:project-ids ["p2"]})))
    (is (= ["b"] (ids {:project-id "p2" :project-ids ["p1" "p2"]})))
    (is (= [] (ids {:project-id "p3" :project-ids ["p1" "p2"]})))
    (is (= ["z"] (ids {:tags ["a" "b"]})))
    (is (= ["b" "c" "d"] (ids {:tags ["a"] :exclude-tags ["b"]})))
    (is (= [] (ids {:exclude-tags ["a" "b"]})))
    (is (= ["b" "z"] (ids {:type "note" :project-ids ["p1" "p2"]
                             :tags ["a"] :exclude-tags ["missing"]})))
    (is (= ["a" "b" "d" "z"] (ids {:type :note :include-expired? true})))
    (testing "expiry ranges compare VarChars and respect strict boundaries"
      (is (= ["a"] (filtered-ids "expires != \"\" and expires < \"2020-01-01\"")))
      (is (= ["b"] (filtered-ids "expires != \"\" and expires > \"2020-01-01\" and expires < \"3000-01-01\"")))
      (is (= [] (filtered-ids "expires > \"2000-01-01\" and expires < \"2999-01-01\""))))
    (testing "parenthesized expiry filters compose with keyset cursors"
      (is (= ["b" "c" "d" "z"]
             (filtered-ids "((expires == \"\" or expires > \"2020-01-01\")) and id > \"a\""))))
    (testing "not binds before and, which binds before or"
      (is (= ["b" "c"] (filtered-ids "id == \"b\" or id == \"c\" and not type == \"note\"")))
      (is (= ["c"] (filtered-ids "(id == \"b\" or id == \"c\") and not (type == \"note\")"))))))

(deftest tag-filters-match-whole-tags
  (let [row  (fn [id tags] {:id id :type "note" :expires "" :tags (schema/tags->str tags)})
        rows [(row "a" ["carto"])
              (row "b" ["carto-lab" "sandbox"])
              (row "c" ["tool:carto_search"])
              (row "d" ["url:https://example.org/x" "scope:project:hive"])
              (row "e" ["scope:project:hive-store"])
              (row "f" ["say \"hi\"" "a\\b" "caf\u00e9"])]
        ids  (fn [opts] (mapv :id (scalar-rows rows {:filter (schema/build-filter-expr opts)})))]
    (testing "an excluded tag hides only the entries that carry it"
      (is (= ["b" "c" "d" "e" "f"] (ids {:exclude-tags ["carto"]})))
      (is (= ["a" "c" "d" "e" "f"] (ids {:exclude-tags ["carto-lab"]}))))
    (testing "a required tag does not match a longer tag"
      (is (= ["a"] (ids {:tags ["carto"]})))
      (is (= ["d"] (ids {:tags ["scope:project:hive"]}))))
    (testing "characters JSON escapes are matched in their stored form"
      (is (= ["d"] (ids {:tags ["url:https://example.org/x"]})))
      (is (= ["f"] (ids {:tags ["say \"hi\""]})))
      (is (= ["f"] (ids {:tags ["a\\b"]})))
      (is (= ["f"] (ids {:tags ["caf\u00e9"]}))))
    (testing "a keyword tag matches the string it is stored as"
      (is (= ["a"] (ids {:tags [:carto]}))))))

(deftest every-case-is-classified-once
  (let [all  (set conformance/case-ids)
        gaps (set (keys fake-gaps))]
    (is (seq all) "the suite lists its cases")
    (is (empty? (set/intersection fake-cases gaps)) "no case is both run and a gap")
    (is (= #{} (set/difference all fake-cases gaps)) "every case is classified")
    (is (= #{} (set/difference (set/union fake-cases gaps) all)) "no stale ids")))

(deftest milvus-over-the-fake-honours-the-conformance-suite
  (doseq [id (sort fake-cases)]
    (testing (name id)
      (is (= :ran (conformance/run-case fake-store {} id)) (str id)))))
