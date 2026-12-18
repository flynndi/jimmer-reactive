create table book_store (
    id bigint primary key,
    name varchar(100) not null unique,
    website varchar(200)
);

create table book (
    id bigint primary key,
    name varchar(100) not null,
    edition integer not null,
    price decimal(10, 2) not null,
    store_id bigint references book_store(id),
    unique (name, edition)
);

create table author (
    id bigint primary key,
    first_name varchar(50) not null,
    last_name varchar(50) not null,
    gender char(1) not null check (gender in ('M', 'F')),
    unique (first_name, last_name)
);

create table book_author_mapping (
    book_id bigint references book(id) on delete cascade,
    author_id bigint references author(id) on delete cascade,
    primary key (book_id, author_id)
);

create table tree_node (
    id bigint primary key,
    name varchar(100) not null,
    parent_id bigint references tree_node(id)
);

insert into book_store (id, name, website) values
    (1, 'O''REILLY', 'https://www.oreilly.com'),
    (2, 'MANNING', null);

insert into book (id, name, edition, price, store_id) values
    (1, 'Learning GraphQL', 1, 50.00, 1),
    (2, 'Learning GraphQL', 2, 55.00, 1),
    (3, 'GraphQL in Action', 1, 80.00, 2);

insert into author (id, first_name, last_name, gender) values
    (1, 'Eve', 'Procello', 'F'),
    (2, 'Alex', 'Banks', 'M'),
    (3, 'Samer', 'Buna', 'M');

insert into book_author_mapping (book_id, author_id) values
    (1, 1), (1, 2), (2, 1), (2, 2), (3, 3);

insert into tree_node (id, name, parent_id) values
    (1, 'Home', null),
    (2, 'Books', 1),
    (3, 'Languages', 2);

create table user_role (
    id bigint primary key,
    user_id varchar(64) not null,
    role_id varchar(64) not null,
    delete_flag boolean not null default false
);

insert into user_role (id, user_id, role_id, delete_flag) values
    (1, 'alice', 'admin', false),
    (2, 'bob', 'reader', false),
    (3, 'alice', 'reader', true);
