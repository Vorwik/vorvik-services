"""Phase 16 (RFQ R1): Multi-Category Accommodations, Dormitory Halls & Beds, Facilities Inheritance & Multi-Photo Schema."""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

DEFAULT_FACILITY_PRESETS: tuple[tuple[str, str, str, str], ...] = (
    ("AIR_CONDITIONING", "Air Conditioning", "Climate", "snowflake"),
    ("WIFI", "Wi-Fi", "Connectivity", "wifi"),
    ("ATTACHED_BATHROOM", "Attached Bathroom", "Bathroom", "bath"),
    ("HOT_WATER", "Hot Water", "Bathroom", "flame"),
    ("TELEVISION", "Television", "Entertainment", "tv"),
    ("REFRIGERATOR", "Refrigerator", "Kitchen & Refreshments", "refrigerator"),
    ("BALCONY", "Balcony", "Outdoor & View", "sun"),
    ("SEA_VIEW", "Sea View", "Outdoor & View", "waves"),
    ("PRIVATE_GARDEN", "Private Garden", "Outdoor & View", "trees"),
    ("SHARED_BATHROOM", "Shared Bathroom", "Bathroom", "droplets"),
    ("KITCHEN_ACCESS", "Kitchen Access", "Kitchen & Refreshments", "utensils"),
    ("PARKING", "Parking", "Services", "car"),
    ("WORKSPACE", "Workspace", "Comfort", "laptop"),
)

PHASE16_R1_DDL: tuple[str, ...] = (
    """
    ALTER TABLE prop.room_types
        ADD COLUMN IF NOT EXISTS category VARCHAR(24) NOT NULL DEFAULT 'standard_room',
        ADD COLUMN IF NOT EXISTS bedroom_count INT NOT NULL DEFAULT 1
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'chk_prop_room_types_category'
              AND conrelid = 'prop.room_types'::regclass
        ) THEN
            ALTER TABLE prop.room_types
                ADD CONSTRAINT chk_prop_room_types_category
                CHECK (category IN ('standard_room', 'dormitory_hall', 'dormitory_bed', 'villa'));
        END IF;
    END $$;
    """,
    """
    ALTER TABLE prop.rooms
        ADD COLUMN IF NOT EXISTS category VARCHAR(24) NOT NULL DEFAULT 'standard_room',
        ADD COLUMN IF NOT EXISTS parent_unit_id UUID REFERENCES prop.rooms(id) ON DELETE RESTRICT,
        ADD COLUMN IF NOT EXISTS unit_name VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS description TEXT NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS max_adults INT,
        ADD COLUMN IF NOT EXISTS max_children INT,
        ADD COLUMN IF NOT EXISTS total_capacity INT,
        ADD COLUMN IF NOT EXISTS bedroom_count INT,
        ADD COLUMN IF NOT EXISTS bed_config VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS location_label VARCHAR(120) NOT NULL DEFAULT '',
        ADD COLUMN IF NOT EXISTS operational_status VARCHAR(32) NOT NULL DEFAULT 'Available'
    """,
    """
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'chk_prop_rooms_category'
              AND conrelid = 'prop.rooms'::regclass
        ) THEN
            ALTER TABLE prop.rooms
                ADD CONSTRAINT chk_prop_rooms_category
                CHECK (category IN ('standard_room', 'dormitory_hall', 'dormitory_bed', 'villa'));
        END IF;
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'chk_prop_rooms_dorm_parent'
              AND conrelid = 'prop.rooms'::regclass
        ) THEN
            ALTER TABLE prop.rooms
                ADD CONSTRAINT chk_prop_rooms_dorm_parent
                CHECK ((category <> 'dormitory_bed') OR parent_unit_id IS NOT NULL);
        END IF;
    END $$;
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_rooms_parent_unit
        ON prop.rooms (parent_unit_id)
        WHERE parent_unit_id IS NOT NULL
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_rooms_prop_category
        ON prop.rooms (organization_id, property_id, category, is_active)
    """,
    """
    CREATE TABLE IF NOT EXISTS prop.facilities (
        id               UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id  UUID NOT NULL,
        property_id      UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        code             VARCHAR(64) NOT NULL,
        name             VARCHAR(120) NOT NULL,
        category         VARCHAR(48) NOT NULL DEFAULT 'General',
        icon             VARCHAR(48) NOT NULL DEFAULT 'check',
        is_system_preset BOOLEAN NOT NULL DEFAULT FALSE,
        is_active        BOOLEAN NOT NULL DEFAULT TRUE,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (property_id, code)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_facilities_prop
        ON prop.facilities (organization_id, property_id, is_active)
    """,
    """
    CREATE TABLE IF NOT EXISTS prop.room_type_facilities (
        organization_id UUID NOT NULL,
        room_type_id    UUID NOT NULL REFERENCES prop.room_types(id) ON DELETE CASCADE,
        facility_id     UUID NOT NULL REFERENCES prop.facilities(id) ON DELETE CASCADE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (room_type_id, facility_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS prop.room_unit_facilities (
        organization_id UUID NOT NULL,
        room_id         UUID NOT NULL REFERENCES prop.rooms(id) ON DELETE CASCADE,
        facility_id     UUID NOT NULL REFERENCES prop.facilities(id) ON DELETE CASCADE,
        state           VARCHAR(16) NOT NULL DEFAULT 'include' CHECK (state IN ('include', 'exclude')),
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (room_id, facility_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS prop.accommodation_photos (
        id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
        organization_id UUID NOT NULL,
        property_id     UUID NOT NULL REFERENCES prop.properties(id) ON DELETE CASCADE,
        room_type_id    UUID REFERENCES prop.room_types(id) ON DELETE CASCADE,
        room_id         UUID REFERENCES prop.rooms(id) ON DELETE CASCADE,
        storage_backend VARCHAR(24) NOT NULL DEFAULT 'local',
        object_key      VARCHAR(255) NOT NULL DEFAULT '',
        url             TEXT NOT NULL,
        caption         VARCHAR(240) NOT NULL DEFAULT '',
        mime_type       VARCHAR(64) NOT NULL DEFAULT 'image/webp',
        size_bytes      INT NOT NULL DEFAULT 0,
        sort_order      INT NOT NULL DEFAULT 0,
        is_primary      BOOLEAN NOT NULL DEFAULT FALSE,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT chk_prop_photo_target CHECK ((room_type_id IS NOT NULL) OR (room_id IS NOT NULL))
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_prop_accom_photos_target
        ON prop.accommodation_photos (organization_id, property_id, room_type_id, room_id, sort_order)
    """,
    # Strict PostgreSQL RLS on all R1 relational tables
    "ALTER TABLE prop.facilities ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_facilities ON prop.facilities",
    """
    CREATE POLICY tenant_rls_prop_facilities ON prop.facilities
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE prop.room_type_facilities ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_rt_facilities ON prop.room_type_facilities",
    """
    CREATE POLICY tenant_rls_prop_rt_facilities ON prop.room_type_facilities
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE prop.room_unit_facilities ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_ru_facilities ON prop.room_unit_facilities",
    """
    CREATE POLICY tenant_rls_prop_ru_facilities ON prop.room_unit_facilities
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    "ALTER TABLE prop.accommodation_photos ENABLE ROW LEVEL SECURITY",
    "DROP POLICY IF EXISTS tenant_rls_prop_accom_photos ON prop.accommodation_photos",
    """
    CREATE POLICY tenant_rls_prop_accom_photos ON prop.accommodation_photos
        USING (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
        WITH CHECK (organization_id = NULLIF(current_setting('app.current_org_id', true), '')::uuid)
    """,
    # Backfill operational_status cleanly for existing rooms without overwriting live state
    """
    UPDATE prop.rooms
    SET operational_status = CASE
        WHEN occupancy = 'Out of Order' THEN 'Out of Order'
        WHEN occupancy = 'Maintenance' THEN 'Maintenance'
        WHEN occupancy = 'Occupied' THEN 'Occupied'
        WHEN occupancy = 'Reserved' THEN 'Reserved'
        WHEN housekeeping IN ('Cleaning', 'Dirty') THEN 'Cleaning'
        ELSE 'Available'
    END
    WHERE operational_status = 'Available'
      AND (occupancy <> 'Available' OR housekeeping IN ('Cleaning', 'Dirty'))
    """,
    # Database-level concurrency-safe trigger preventing Dormitory Hall <-> Bed overlap on res.reservations
    """
    CREATE OR REPLACE FUNCTION res.fn_enforce_dormitory_hall_bed_conflict()
    RETURNS trigger AS $$
    DECLARE
        v_room RECORD;
        v_lock_root UUID;
        v_conflict_code TEXT;
    BEGIN
        IF NEW.booking_status IN ('Cancelled', 'Checked Out', 'No-Show') THEN
            RETURN NEW;
        END IF;

        IF NEW.property_id IS NULL OR NEW.room_number IS NULL OR NEW.stay_range IS NULL THEN
            RETURN NEW;
        END IF;

        SELECT id, category, parent_unit_id, occupancy, operational_status
        INTO v_room
        FROM prop.rooms
        WHERE property_id = NEW.property_id
          AND room_number = NEW.room_number
          AND is_active = TRUE
        LIMIT 1;

        IF NOT FOUND THEN
            RETURN NEW;
        END IF;

        IF v_room.category IN ('dormitory_hall', 'dormitory_bed') THEN
            v_lock_root := COALESCE(v_room.parent_unit_id, v_room.id);
            PERFORM pg_advisory_xact_lock(
                hashtext('dorm:' || NEW.property_id::text || ':' || v_lock_root::text)
            );
        END IF;

        IF v_room.category = 'dormitory_bed' AND v_room.parent_unit_id IS NOT NULL THEN
            SELECT r.code INTO v_conflict_code
            FROM res.reservations r
            JOIN prop.rooms h ON h.id = v_room.parent_unit_id
            WHERE r.property_id = NEW.property_id
              AND r.room_number = h.room_number
              AND r.id <> NEW.id
              AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
              AND r.stay_range && NEW.stay_range
            LIMIT 1;

            IF v_conflict_code IS NOT NULL THEN
                RAISE EXCEPTION
                    'DORMITORY_HALL_EXCLUSIVE_CONFLICT: Parent dormitory hall is exclusively booked (%) for overlapping dates',
                    v_conflict_code
                    USING ERRCODE = '23P01';
            END IF;
        ELSIF v_room.category = 'dormitory_hall' THEN
            SELECT r.code INTO v_conflict_code
            FROM res.reservations r
            JOIN prop.rooms b
              ON b.property_id = r.property_id
             AND b.room_number = r.room_number
            WHERE b.parent_unit_id = v_room.id
              AND b.is_active = TRUE
              AND r.id <> NEW.id
              AND r.booking_status NOT IN ('Cancelled', 'Checked Out', 'No-Show')
              AND r.stay_range && NEW.stay_range
            LIMIT 1;

            IF v_conflict_code IS NOT NULL THEN
                RAISE EXCEPTION
                    'DORMITORY_BED_CONFLICT: At least one bed in this dormitory hall already has an overlapping reservation (%)',
                    v_conflict_code
                    USING ERRCODE = '23P01';
            END IF;
        END IF;

        RETURN NEW;
    END;
    $$ LANGUAGE plpgsql;
    """,
    """
    DO $$
    BEGIN
        IF to_regclass('res.reservations') IS NOT NULL THEN
            DROP TRIGGER IF EXISTS trg_enforce_dormitory_hall_bed_conflict ON res.reservations;
            CREATE TRIGGER trg_enforce_dormitory_hall_bed_conflict
                BEFORE INSERT OR UPDATE OF property_id, room_number, check_in_date, check_out_date, booking_status
                ON res.reservations
                FOR EACH ROW
                EXECUTE FUNCTION res.fn_enforce_dormitory_hall_bed_conflict();
        END IF;
    END $$;
    """,
)


async def ensure_property_default_facilities(
    session: AsyncSession, organization_id: str, property_id: str
) -> None:
    """Seed standard editable facility presets for a property if it has none yet."""
    cnt = (
        await session.execute(
            text("SELECT COUNT(*) FROM prop.facilities WHERE property_id = :pid"),
            {"pid": property_id},
        )
    ).scalar() or 0
    if int(cnt) > 0:
        return
    for code, name, cat, icon in DEFAULT_FACILITY_PRESETS:
        await session.execute(
            text(
                """
                INSERT INTO prop.facilities (organization_id, property_id, code, name, category, icon, is_system_preset)
                VALUES (:org, :pid, :code, :name, :cat, :icon, TRUE)
                ON CONFLICT (property_id, code) DO NOTHING
                """
            ),
            {
                "org": organization_id,
                "pid": property_id,
                "code": code,
                "name": name,
                "cat": cat,
                "icon": icon,
            },
        )


async def ensure_phase16_r1_schema(session: AsyncSession) -> None:
    """Idempotently ensure R1 tables, columns, indexes, RLS policies & dormitory conflict trigger exist."""
    ready = (
        await session.execute(
            text(
                """
                SELECT (
                    to_regclass('prop.facilities') IS NOT NULL
                    AND to_regclass('prop.accommodation_photos') IS NOT NULL
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'prop' AND table_name = 'rooms' AND column_name = 'parent_unit_id'
                    )
                    AND EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = 'prop' AND table_name = 'room_types' AND column_name = 'category'
                    )
                    AND EXISTS (
                        SELECT 1 FROM pg_trigger
                        WHERE tgname = 'trg_enforce_dormitory_hall_bed_conflict'
                    )
                )
                """
            )
        )
    ).scalar()
    if ready:
        return
    for ddl in PHASE16_R1_DDL:
        await session.execute(text(ddl))
    await session.commit()
