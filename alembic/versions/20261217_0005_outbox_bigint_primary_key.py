"""Outbox 기본키를 자동 증가 BIGINT로 바꾼다

uuid4 event_id가 기본키(클러스터드 인덱스)면 새 행이 B-tree 중간 아무 곳에나
끼어들어 page split과 디스크 재읽기가 생긴다. 행이 쌓여 인덱스가 buffer pool보다
커지면 insert가 느려진다.

- 기본키: 새 컬럼 id (BIGINT UNSIGNED AUTO_INCREMENT). 새 행은 항상 끝에 붙는다.
- event_id: UUID 그대로 둔다. 밖으로 나가는 이벤트 신원이며 Debezium EventRouter와
  Silver 중복 제거가 쓴다. UUID는 충돌 확률이 사실상 0이고 중복은 Silver가 걸러내므로
  UNIQUE 제약은 두지 않는다(쓰기 비용을 줄이려는 결정).

기존 행의 id는 테이블 재작성 때 옛 기본키(event_id) 순서로 매겨지므로 시간 순서가 아니다.
id는 내부 저장용이라 순서에 의미를 두지 않는다.

이 ALTER는 테이블 전체를 다시 쓰고, 자동 증가 컬럼 추가라 그동안 쓰기가 막힌다.

Revision ID: 20261217_0005
Revises: 20261209_0004
"""

from alembic import op


revision = "20261217_0005"
down_revision = "20261209_0004"


def upgrade() -> None:
    # 자동 증가 컬럼은 추가하는 순간 키여야 하므로 기본키 교체를 한 문장으로 한다.
    op.execute(
        "ALTER TABLE outbox_events "
        "DROP PRIMARY KEY, "
        "ADD COLUMN id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY FIRST"
    )


def downgrade() -> None:
    # 되돌리기는 event_id를 다시 기본키로 만든다. event_id가 겹치는 행이 있으면 실패한다.
    op.execute(
        "ALTER TABLE outbox_events "
        "DROP PRIMARY KEY, "
        "DROP COLUMN id, "
        "ADD PRIMARY KEY (event_id)"
    )
