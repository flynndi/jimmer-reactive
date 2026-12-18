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
