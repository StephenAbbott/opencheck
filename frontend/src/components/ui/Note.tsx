/**
 * Note: explanatory text behind one button, opened in place.
 *
 * A QuickCheck report was about half explanation: what each source is, what
 * its list leaves out, how a value was summed. All of it matters and very
 * little of it is what a reader came for, so it now opens the way a risk
 * signal does: press a button with words on it, and one box opens in the card.
 *
 * The rule for what may go behind the button: **a limit without which the
 * finding would read stronger than it is stays in view**, in a few words
 * (`lib/sourceNotes.ts`). Everything else goes in the box.
 *
 * - `NotesProvider` keeps one note open at a time, and holds the "Show all
 *   notes" switch. Without a provider each note keeps its own state.
 * - `useNote` + `NoteButton` + `NoteBox` are the three parts, because the
 *   button sits in a header and the box under it.
 * - `NoteRow` is one heading and its text. Inside a `NoteSlot` (a source card)
 *   it renders into that card's box, and only while the box is open, so a
 *   list deep in the card can add to the card's one note. Outside a slot it is
 *   a plain paragraph where it stands: a note is never lost.
 *
 * In flow, never floating, for the reason `Explain` gives.
 */
import {
  createContext,
  useCallback,
  useContext,
  useId,
  useMemo,
  useRef,
  useState,
  type ReactNode,
  type RefObject,
} from "react";
import { createPortal } from "react-dom";

import { Button } from "./Button";
import { Icon } from "./Icon";

interface NotesState {
  showAll: boolean;
  setShowAll: (on: boolean) => void;
  isOpen: (id: string) => boolean;
  setOpen: (id: string, open: boolean) => void;
}

const NotesContext = createContext<NotesState | null>(null);

export function NotesProvider({ children }: { children: ReactNode }) {
  const [showAll, setShowAllState] = useState(false);
  const [openId, setOpenId] = useState<string | null>(null);
  // Notes the reader closed while "Show all notes" is on.
  const [closed, setClosed] = useState<ReadonlySet<string>>(new Set());

  const setShowAll = useCallback((on: boolean) => {
    setShowAllState(on);
    setOpenId(null);
    setClosed(new Set());
  }, []);
  const state = useMemo<NotesState>(
    () => ({
      showAll,
      setShowAll,
      isOpen: (id) => (showAll ? !closed.has(id) : openId === id),
      setOpen: (id, open) => {
        if (showAll) {
          setClosed((prev) => {
            const next = new Set(prev);
            if (open) next.delete(id);
            else next.add(id);
            return next;
          });
        } else {
          setOpenId((current) => (open ? id : current === id ? null : current));
        }
      },
    }),
    [showAll, setShowAll, openId, closed],
  );
  return <NotesContext.Provider value={state}>{children}</NotesContext.Provider>;
}

export interface NoteHandle {
  id: string;
  open: boolean;
  toggle: () => void;
  close: () => void;
  buttonRef: RefObject<HTMLButtonElement>;
}

export function useNote(): NoteHandle {
  const id = useId();
  const shared = useContext(NotesContext);
  const [own, setOwn] = useState(false);
  const buttonRef = useRef<HTMLButtonElement>(null);
  const open = shared ? shared.isOpen(id) : own;
  const set = (next: boolean) => (shared ? shared.setOpen(id, next) : setOwn(next));
  return {
    id,
    open,
    toggle: () => set(!open),
    // Closing from inside the box removes the control that had focus.
    close: () => {
      set(false);
      buttonRef.current?.focus();
    },
    buttonRef,
  };
}

export function NoteButton({
  note,
  children,
  about,
  iconOnlyOnPhone = false,
}: {
  note: NoteHandle;
  /** The words on the button: "About this source". */
  children: ReactNode;
  /** What it is about, for a reader who hears the button out of place. */
  about?: string;
  iconOnlyOnPhone?: boolean;
}) {
  return (
    <Button
      ref={note.buttonRef}
      variant="ghost"
      size="sm"
      aria-expanded={note.open}
      aria-controls={note.id}
      onClick={note.toggle}
      className="-mx-2 shrink-0 !px-2 font-normal"
    >
      <span
        aria-hidden="true"
        className={`inline-flex h-[18px] w-[18px] shrink-0 items-center justify-center rounded-full border border-current text-oo-meta font-semibold leading-none ${
          note.open ? "bg-oo-soft" : ""
        }`}
      >
        i
      </span>
      <span className={iconOnlyOnPhone ? "sr-only sm:not-sr-only" : ""}>{children}</span>
      {about && <span className="sr-only">({about})</span>}
    </Button>
  );
}

const ROWS = "m-0 flex flex-col gap-1.5 empty:hidden";

export function NoteBox({
  note,
  title,
  children,
  after,
  onSlot,
  className = "",
}: {
  note: NoteHandle;
  title: string;
  /** `NoteRow`s. */
  children?: ReactNode;
  /** `NoteRow`s that come after the slot's. */
  after?: ReactNode;
  /** Receives the element that `NoteRow`s elsewhere in the card render into. */
  onSlot?: (el: HTMLElement | null) => void;
  className?: string;
}) {
  if (!note.open) return null;
  return (
    <div
      id={note.id}
      role="region"
      aria-label={title}
      className={`rounded-oo border border-l-4 border-oo-softBorder border-l-oo-blue bg-white px-4 py-3 text-oo-small leading-[1.6] text-oo-ink ${className}`}
    >
      <div className="mb-1.5 flex items-start justify-between gap-3">
        <p className="m-0 text-oo-lead font-bold">{title}</p>
        <Button
          variant="ghost"
          size="sm"
          className="-mr-2 -mt-1.5 !px-2"
          aria-label={`Close ${title}`}
          onClick={note.close}
        >
          <Icon name="close" size={16} />
        </Button>
      </div>
      {/* Rows render in place inside the box, whatever slot is around it. */}
      <NoteSlotContext.Provider value={IN_BOX}>
        <div className="flex flex-col gap-1.5">
          <dl className={ROWS}>{children}</dl>
          {onSlot && <dl ref={onSlot} className={ROWS} />}
          {after && <dl className={ROWS}>{after}</dl>}
        </div>
      </NoteSlotContext.Provider>
    </div>
  );
}

const IN_BOX = "box" as const;
/** undefined: no card around. null: a card whose note is closed. */
const NoteSlotContext = createContext<HTMLElement | typeof IN_BOX | null | undefined>(undefined);

export function NoteSlot({ slot, children }: { slot: HTMLElement | null; children: ReactNode }) {
  return <NoteSlotContext.Provider value={slot}>{children}</NoteSlotContext.Provider>;
}

export function NoteRow({ heading, children }: { heading: string; children: ReactNode }) {
  const slot = useContext(NoteSlotContext);
  if (slot === undefined) {
    return <p className="mt-2 max-w-[80ch] text-oo-meta leading-[1.5] text-oo-muted">{children}</p>;
  }
  if (slot === null) return null;
  const row = (
    <div className="grid grid-cols-1 gap-x-3 sm:grid-cols-[150px_1fr]">
      <dt className="font-semibold text-oo-muted">{heading}</dt>
      <dd className="m-0 min-w-0 max-w-[76ch] break-words">{children}</dd>
    </div>
  );
  return slot === IN_BOX ? row : createPortal(row, slot);
}

/** "Show all notes": for a reader who wants every note open, or to print. */
export function ShowAllNotes() {
  const notes = useContext(NotesContext);
  if (!notes) return null;
  return (
    <label className="inline-flex cursor-pointer select-none items-center gap-2 text-oo-small font-medium text-oo-ink">
      <input
        type="checkbox"
        role="switch"
        checked={notes.showAll}
        onChange={(e) => notes.setShowAll(e.target.checked)}
        className="peer sr-only"
      />
      <span
        aria-hidden="true"
        className={`inline-flex h-5 w-9 shrink-0 items-center rounded-full p-0.5 transition-colors peer-focus-visible:outline peer-focus-visible:outline-2 peer-focus-visible:outline-offset-2 peer-focus-visible:outline-oo-blue ${
          notes.showAll ? "justify-end bg-oo-blue" : "bg-oo-muted"
        }`}
      >
        <span className="h-4 w-4 rounded-full bg-white" />
      </span>
      Show all notes
    </label>
  );
}
