-- Kotlin 서버의 Flyway 이력(V2026_10_24_1 ~ V2026_12_06_3)을 합친 최종 스키마
create table attachments (
    id           uuid         primary key,
    uploader_id  uuid         not null,
    batch_id     uuid         not null,
    source       varchar(50)  not null,
    source_id    varchar(255),
    type         varchar(20)  not null,
    file_name    varchar(255) not null,
    content_type varchar(100) not null,
    size         bigint       not null,
    position     integer      not null,
    object_key   varchar(255) not null,
    status       varchar(20)  not null,
    created_at   timestamptz  not null,
    uploaded_at  timestamptz,
    constraint unq_attachments_object_key unique (object_key)
);

create unique index unq_attachments_batch_position on attachments (batch_id, position);
create index idx_attachments_batch_id on attachments (uploader_id, batch_id);
