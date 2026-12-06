(ns hive-milvus.fake-milvus
  "Test-only in-memory milvus-clj client: implements the client ports
   (IMilvusCore, IMilvusAdmin, IMilvusExtras, ILivenessProbe) over an atom of
   collection -> {id record}. No transport, no network.

   `install!` puts one in milvus-clj's client slot (the slot `connect!` fills
   with a real transport) and a matching IEmbedder in hive-milvus's embedding
   port; `uninstall!` restores both."
  (:require [clojure.data.json :as json]
            [clojure.string :as str]
            [hive-milvus.embed.fake :as fake-embed]
            [hive-milvus.embed.port :as port]
            [hive-milvus.store.index :as index]
            [milvus-clj.api]
            [milvus-clj.client :as client]))

(def collection
  "The single collection the fake embedder routes every type to."
  "hive_mcp_memory")

(defn- like-pattern
  "Milvus LIKE on a VarChar: % is any span, _ one character. Other regex
   metacharacters are literal. This deliberately matches the serialized tags
   column, not an idealised tag set."
  [pattern]
  (re-pattern
   (str "(?s)"
        (apply str (map #(case %
                          \% ".*"
                          \_ "."
                          (java.util.regex.Pattern/quote (str %)))
                        pattern)))))

(defn- scalar-predicate
  "Compile the VarChar filters emitted by store.schema/build-filter-expr,
   expiry/duplicate lookups, and the id walkers. Boolean precedence is
   not > and > or; quoted strings are data, never evaluated. Ranges compare
   strings, as Milvus does for id and ISO timestamps. Reject unknown syntax
   rather than match all rows."
  [filter-expr]
  (if (str/blank? filter-expr)
    (constantly true)
    (let [tokens (volatile! (map second (re-seq #"\s*(\"(?:\\.|[^\"\\])*\"|==|!=|>=|<=|[><()\[\],]|[a-z_]+|\S)"
                                              filter-expr)))]
      (letfn [(unsupported! []
                (throw (ex-info "Unsupported fake Milvus scalar filter"
                                {:filter filter-expr :token (first @tokens)})))
              (pop! []
                (let [token (first @tokens)]
                  (vswap! tokens rest)
                  token))
              (accept! [token]
                (when (= token (first @tokens))
                  (pop!)
                  true))
              (expect! [token]
                (or (accept! token) (unsupported!)))
              (literal! []
                (if (some->> (first @tokens) (re-matches #"\"(?:\\.|[^\"\\])*\""))
                  (json/read-str (pop!))
                  (unsupported!)))
              (values! []
                (expect! "[")
                (if (accept! "]")
                  #{}
                  (loop [values #{(literal!)}]
                    (if (accept! ",")
                      (recur (conj values (literal!)))
                      (do (expect! "]") values)))))
              (comparison! []
                (let [field (keyword (pop!))
                      _ (when-not (#{:id :type :project_id :tags :expires
                                     :content_hash :created :updated} field)
                          (unsupported!))
                      op (pop!)
                      pred (case op
                             "in" (let [values (values!)] #(contains? values %))
                             "like" (let [pattern (like-pattern (literal!))]
                                      #(boolean (re-matches pattern %)))
                             (let [value (literal!)]
                               (case op
                                 "==" #(= % value)
                                 "!=" #(not= % value)
                                 ">" #(pos? (compare % value))
                                 ">=" #(not (neg? (compare % value)))
                                 "<" #(neg? (compare % value))
                                 "<=" #(not (pos? (compare % value)))
                                 (unsupported!))))]
                  #(pred (get % field ""))))
              (atom! []
                (cond
                  (accept! "not") (complement (atom!))
                  (accept! "(") (let [pred (or!)] (expect! ")") pred)
                  :else (comparison!)))
              (and! []
                (loop [left (atom!)]
                  (if (accept! "and")
                    (let [right (atom!)] (recur #(and (left %) (right %))))
                    left)))
              (or! []
                (loop [left (and!)]
                  (if (accept! "or")
                    (let [right (and!)] (recur #(or (left %) (right %))))
                    left)))]
        (let [pred (or!)]
          (when (seq @tokens) (unsupported!))
          pred)))))

(defn- missing! [coll]
  (throw (ex-info (str "collection not found[collection=" coll "]") {:status 100})))

(defn- rows-of [db coll]
  (or (get @db coll) (missing! coll)))

(defrecord FakeClient [db]
  client/IMilvusCore
  (-has-collection [_ coll] (contains? @db coll))
  (-load-collection [_ coll] {:collection-name coll :status :loaded})
  (-insert [this coll records opts] (client/-upsert this coll records opts))
  (-upsert [_ coll records _opts]
    (rows-of db coll)
    (swap! db update coll into (map (juxt :id identity)) records)
    {:count (count records) :mutation :upsert})
  (-delete [_ coll ids _opts]
    (rows-of db coll)
    (swap! db update coll #(apply dissoc % ids))
    {:deleted (count ids)})
  (-get [_ coll ids _opts]
    (let [rows (rows-of db coll)]
      (into [] (keep rows) ids)))
  (-query [_ coll _q] (rows-of db coll) [])
  (-query-scalar [_ coll {:keys [limit output-fields] filter-expr :filter}]
    (let [rows (rows-of db coll)
          pred (scalar-predicate filter-expr)
          hits (sort-by :id (filter pred (vals rows)))
          fields (when (seq output-fields) (conj (mapv keyword output-fields) :id))]
      (mapv #(if fields (select-keys % fields) %)
            (cond->> hits limit (take limit)))))
  (-close [_] nil)

  client/IMilvusAdmin
  (-create-collection [_ coll _opts]
    (swap! db update coll #(or % {}))
    {:collection-name coll :status :created})
  (-drop-collection [_ coll]
    (swap! db dissoc coll)
    {:collection-name coll :status :dropped})
  (-describe [_ coll] {:collection-name coll})

  client/IMilvusExtras
  (-list-collections [_] (vec (keys @db)))
  (-release-collection [_ _coll] nil)
  (-flush-collection [_ _coll] nil)
  (-create-index [_ _coll _opts] nil)
  (-drop-index [_ _coll _field] nil)

  client/ILivenessProbe
  (-probe! [_] true))

(defn fake-client
  "A FakeClient over a fresh, empty database."
  []
  (->FakeClient (atom {})))

(def ^:private client-slot
  "milvus-clj.api's client slot: the atom `connect!` resets with a transport.
   milvus-clj 0.2.5 exposes no public setter for it (only `connect!`, which
   always builds a real transport, and `disconnect!`), so the private var is
   read here; `milvus-clj.api` is required above so the var is loaded."
  @#'milvus-clj.api/default-client)

(defn- embedder
  "Every type routes to `collection`, whose name declares 768 dimensions
   (`naming/dim-of`), so every vector is 768 wide."
  []
  (let [v       (vec (repeat 768 0.1))
        routing {:collection-name collection :dimension 768
                 :max-tokens 2048 :provider-key :fake}]
    (fake-embed/embedder
     {:embed-entry                 (fn [& _] {:ok v})
      :embed-text                  (fn [& _] v)
      :routing-for-type            (constantly routing)
      :routing-for-type+size       (constantly routing)
      :collection-names            (constantly [collection])
      :configured-collection-names (constantly [collection])
      :dimension-for-collection    (constantly 768)
      :provider-available-for?     (constantly true)
      :collection-backed?          (constantly true)})))

(defn install!
  "Install a fresh fake client and the fake embedder. Returns a fn that
   restores what was there before."
  []
  (let [prev-client @client-slot
        prev-embed  (port/current)]
    (reset! client-slot (fake-client))
    (port/set-embedder! (embedder))
    (reset! index/loaded-collections #{})
    (reset! index/indexed-collections #{})
    (fn []
      (reset! client-slot prev-client)
      (port/set-embedder! prev-embed)
      (reset! index/loaded-collections #{})
      (reset! index/indexed-collections #{}))))
