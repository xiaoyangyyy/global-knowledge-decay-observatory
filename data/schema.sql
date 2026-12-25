CREATE TABLE batches(batch VARCHAR PRIMARY KEY, lang VARCHAR, updated VARCHAR, "source" VARCHAR, digest VARCHAR, imported VARCHAR, positions BIGINT, unique_added BIGINT);
CREATE TABLE census(batch VARCHAR PRIMARY KEY, all_urls BIGINT, eligible BIGINT);
CREATE TABLE state("key" VARCHAR PRIMARY KEY, "value" VARCHAR);
CREATE TABLE urls(id UBIGINT, url VARCHAR, first_batch VARCHAR);
CREATE TABLE wiki_edges(batch VARCHAR, page_id BIGINT, link_id BIGINT, id UBIGINT);
