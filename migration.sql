ALTER TABLE public.books ADD COLUMN IF NOT EXISTS inventory_number text NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS books_inventory_number_unique ON public.books (lower(inventory_number)) WHERE inventory_number <> '';
