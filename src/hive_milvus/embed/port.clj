;; Copyright (C) 2026 Pedro Gomes Branquinho (BuddhiLW) <pedrogbranquinho@gmail.com>
;;
;; SPDX-License-Identifier: MIT

(ns hive-milvus.embed.port
  "Consumer-owned embedding port + injection slot.

   `IEmbedder` is the boundary hive-milvus calls for every provider
   lookup, routing decision and remote embed. The host injects a
   concrete adapter via `set-embedder!` at boot; a no-op default keeps
   the core loadable and testable standalone (no hive-mcp on the path).

   Protocol methods are `-`-prefixed and dispatch on an injected
   instance; the public fns below deref the slot so call sites stay
   free of `(current)` threading. Method contracts:

     -embed-entry             entry+collection+content => (r/ok vec) |
                              (r/err :embedder/no-provider {…}) |
                              (r/err :embedder/embed-failed {…})
     -embed-text              collection+text => vec (may throw)
     -routing-for-type[+size] memory-type[+content] =>
                              {:collection-name str :dimension int
                               :max-tokens int :provider-key kw} | nil
     -no-embed-type?          memory-type => bool
     -collection-names        => seq of chroma-style names
     -dimension-for-collection collection => int | nil
     -configured-collection-names => seq of chroma-style names
     -provider-available-for? collection => bool
     -collection-backed?      collection => bool"
  (:require [hive-dsl.result :as r]
            [malli.core :as m]))

(defonce ^:private -iembedder-defined? (atom false))

(when (compare-and-set! -iembedder-defined? false true)
  (defprotocol IEmbedder
    (-embed-entry [this entry collection-name content])
    (-embed-text [this collection-name text])
    (-routing-for-type [this memory-type])
    (-routing-for-type+size [this memory-type content])
    (-no-embed-type? [this memory-type])
    (-collection-names [this])
    (-dimension-for-collection [this collection-name])
    (-configured-collection-names [this])
    (-provider-available-for? [this collection-name])
    (-collection-backed? [this collection-name])))

(def Embedder [:fn {:error/message "must satisfy IEmbedder"} #(satisfies? IEmbedder %)])

(def ^:private default-collection "hive-mcp-memory")

(def ^:private default-routing
  {:collection-name default-collection
   :dimension       768
   :max-tokens      2048
   :provider-key    :noop})

(defn- no-provider
  "The err the no-op embedder answers for any embed: no host has installed
   an embedder, so no vector exists to write."
  [collection-name]
  (r/err :embedder/no-provider
         {:collection collection-name
          :hint       (str "no embedder installed: the host must call"
                           " hive-milvus.embed.port/set-embedder! (hive-milvus.embed.adapter/install!)"
                           " before a write is embedded")}))

(defrecord NoopEmbedder []
  IEmbedder
  (-embed-entry [_ _entry collection-name _content] (no-provider collection-name))
  (-embed-text [_ _collection-name _text] [])
  (-routing-for-type [_ _memory-type] default-routing)
  (-routing-for-type+size [_ _memory-type _content] default-routing)
  (-no-embed-type? [_ _memory-type] false)
  (-collection-names [_] [default-collection])
  (-dimension-for-collection [_ _collection-name] nil)
  (-configured-collection-names [_] [default-collection])
  (-provider-available-for? [_ _collection-name] false)
  (-collection-backed? [_ _collection-name] false))

(defonce ^:private noop-embedder (->NoopEmbedder))

(defonce ^:private slot (atom noop-embedder))

(defn set-embedder!
  "Install `embedder` (an IEmbedder) as the process-wide embedding boundary."
  [embedder]
  (when-not (satisfies? IEmbedder embedder)
    (throw (ex-info "Embedder must satisfy IEmbedder"
                    {:type :embedder/invalid-adapter
                     :adapter-class (some-> embedder class str)})))
  (reset! slot embedder))

(m/=> set-embedder! [:=> [:cat Embedder] Embedder])

(defn reset-embedder! [] (set-embedder! noop-embedder))

(m/=> reset-embedder! [:=> [:cat] Embedder])

(defn current
  "The currently-installed IEmbedder (NoopEmbedder until the host injects)."
  []
  @slot)

(m/=> current [:=> [:cat] Embedder])

(defn embed-entry [entry collection-name content]
  (-embed-entry (current) entry collection-name content))

(defn embed-text [collection-name text]
  (-embed-text (current) collection-name text))

(defonce ^:private -iembedderquery-defined? (atom false))

(when (compare-and-set! -iembedderquery-defined? false true)
  (defprotocol IEmbedderQuery
    "Optional extension of IEmbedder: embed the text of a QUERY shaped with a
     named query template. The host decides whether the collection's model
     takes the template."
    (-embed-query [this collection-name template text]
      "collection+template+text => vec (may throw)")))

(defn embed-query
  "Embed the query TEXT for COLLECTION-NAME. With a nil TEMPLATE, or an
   installed embedder that knows no templates, this is `embed-text`."
  [collection-name template text]
  (let [e (current)]
    (if (and template (satisfies? IEmbedderQuery e))
      (-embed-query e collection-name template text)
      (-embed-text e collection-name text))))

(m/=> embed-query [:=> [:cat :string [:maybe :keyword] :string] :any])

(defn routing-for-type [memory-type]
  (-routing-for-type (current) memory-type))

(defn routing-for-type+size [memory-type content]
  (-routing-for-type+size (current) memory-type content))

(defn no-embed-type? [memory-type]
  (-no-embed-type? (current) memory-type))

(defn collection-names []
  (-collection-names (current)))

(defn dimension-for-collection [collection-name]
  (-dimension-for-collection (current) collection-name))

(defn configured-collection-names []
  (-configured-collection-names (current)))

(defn provider-available-for? [collection-name]
  (-provider-available-for? (current) collection-name))

(defn collection-backed? [collection-name]
  (-collection-backed? (current) collection-name))

(defonce ^:private -iembedderbatch-defined? (atom false))

(when (compare-and-set! -iembedderbatch-defined? false true)
  (defprotocol IEmbedderBatch
    "Optional extension of IEmbedder: embed many entries bound for ONE
     collection in a single provider round-trip."
    (-embed-entries [this entries collection-name contents]
      "ENTRIES and CONTENTS are parallel sequentials. Returns a vector of
       Results, one per entry in order: (r/ok vec) | (r/err kw {...}).")))

(extend-type NoopEmbedder
  IEmbedderBatch
  (-embed-entries [_ entries collection-name _contents]
    (mapv (fn [_] (no-provider collection-name)) entries)))

(defonce ^:private -iembedderspace-defined? (atom false))

(when (compare-and-set! -iembedderspace-defined? false true)
  (defprotocol IEmbedderSpace
    "Optional extension of IEmbedder: name the embedding space a routed
     provider writes, so a collection can be stamped with it and checked
     on open (hive-milvus.store.space)."
    (-space-for-routing [this routing]
      "ROUTING is a `routing-for-type` map. Returns an EmbeddingSpace map
       (hive-spi.embeddings.space) or nil when the space cannot be named.")))

(defn space-for-routing
  "The EmbeddingSpace the provider of ROUTING writes, or nil: nil when the
   installed embedder cannot name spaces (the Noop default, an older host)
   or the lookup throws. A nil space leaves the collection unguarded."
  [routing]
  (let [e (current)]
    (when (and routing (satisfies? IEmbedderSpace e))
      (try (-space-for-routing e routing)
           (catch Throwable _ nil)))))

(defn batch-capable?
  "True when the installed embedder can embed a batch in one call."
  []
  (satisfies? IEmbedderBatch (current)))

(m/=> batch-capable? [:=> [:cat] :boolean])

(defn embed-entries
  "Embed ENTRIES (parallel to CONTENTS) for COLLECTION-NAME: one batch call
   when the installed embedder is IEmbedderBatch, else one embed-entry per
   entry. Returns a vector of Results in input order."
  [entries collection-name contents]
  (let [e (current)]
    (if (satisfies? IEmbedderBatch e)
      (vec (-embed-entries e entries collection-name contents))
      (mapv #(-embed-entry e %1 collection-name %2) entries contents))))

(m/=> embed-entries [:=> [:cat [:sequential :any] :string [:sequential :string]]
                     [:vector :map]])