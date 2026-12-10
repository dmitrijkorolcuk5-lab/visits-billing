"""initial

Revision ID: 0001
Revises: 
Create Date: 2026-12-10 10:48:39.460524

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '0001'
down_revision: Union[str, Sequence[str], None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA visits")
    op.execute("CREATE SCHEMA billing")
    op.create_table('billing_records',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('visit_id', sa.Uuid(), nullable=False),
    sa.Column('amount', sa.Numeric(precision=12, scale=2), nullable=False),
    sa.Column('status', sa.Enum('Created', 'Reversed', name='billingstatus', native_enum=False, length=20), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.PrimaryKeyConstraint('id'),
    schema='billing'
    )
    op.create_index('uq_billing_records_active_visit', 'billing_records', ['visit_id'], unique=True, schema='billing', postgresql_where=sa.text("status = 'Created'"))
    op.create_table('processed_events',
    sa.Column('event_id', sa.Uuid(), nullable=False),
    sa.Column('processed_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.PrimaryKeyConstraint('event_id'),
    schema='billing'
    )
    op.create_table('outbox',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('event_type', sa.String(), nullable=False),
    sa.Column('payload', postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    sa.Column('created_at', sa.DateTime(timezone=True), server_default=sa.text('now()'), nullable=False),
    sa.Column('published_at', sa.DateTime(timezone=True), nullable=True),
    sa.PrimaryKeyConstraint('id'),
    schema='visits'
    )
    op.create_index('ix_outbox_unpublished', 'outbox', ['created_at'], unique=False, schema='visits', postgresql_where=sa.text('published_at IS NULL'))
    op.create_table('visits',
    sa.Column('id', sa.Uuid(), nullable=False),
    sa.Column('start_date_time', sa.DateTime(timezone=True), nullable=False),
    sa.Column('end_date_time', sa.DateTime(timezone=True), nullable=False),
    sa.Column('description', sa.String(), nullable=False),
    sa.Column('rate', sa.Numeric(precision=10, scale=2), nullable=False),
    sa.Column('status', sa.Enum('Scheduled', 'In Progress', 'Completed', 'Canceled', 'Missed', name='visitstatus', native_enum=False, length=20), nullable=False),
    sa.PrimaryKeyConstraint('id'),
    schema='visits'
    )


def downgrade() -> None:
    op.drop_table('visits', schema='visits')
    op.drop_index('ix_outbox_unpublished', table_name='outbox', schema='visits', postgresql_where=sa.text('published_at IS NULL'))
    op.drop_table('outbox', schema='visits')
    op.drop_table('processed_events', schema='billing')
    op.drop_index('uq_billing_records_active_visit', table_name='billing_records', schema='billing', postgresql_where=sa.text("status = 'Created'"))
    op.drop_table('billing_records', schema='billing')
    op.execute("DROP SCHEMA billing")
    op.execute("DROP SCHEMA visits")
