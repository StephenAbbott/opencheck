/**
 * NotedSection — a report band with a note behind one button at the right of
 * its title. `PanelSection` with a different title row; see `ui/Note`.
 *
 * Its own file so the homepage, which loads `PanelSection`, does not load the
 * notes with it (`npm run check:bundle`).
 */

import { NoteBox, NoteButton, useNote } from "./Note";
import PanelSection from "./PanelSection";
import { SectionHeading } from "./SectionLabel";

export default function NotedSection({
  title,
  aside,
  id,
  note,
  children,
}: {
  title: React.ReactNode;
  aside?: React.ReactNode;
  id?: string;
  /** What a reader may want to know about the section. `rows` are `NoteRow`s.
   *  Without one the band is a plain `PanelSection`. */
  note?: { label: string; title: string; rows: React.ReactNode };
  children: React.ReactNode;
}) {
  const handle = useNote();
  if (!note) {
    return (
      <PanelSection title={title} aside={aside} id={id}>
        {children}
      </PanelSection>
    );
  }
  return (
    <PanelSection
      id={id}
      head={
        <>
          <div className="mb-2 flex flex-wrap items-center justify-between gap-x-4">
            <div className="flex flex-wrap items-baseline gap-x-4">
              <SectionHeading>{title}</SectionHeading>
              {aside ? <div className="text-oo-small text-oo-muted">{aside}</div> : null}
            </div>
            <NoteButton note={handle}>{note.label}</NoteButton>
          </div>
          <NoteBox note={handle} title={note.title} className="mb-4">
            {note.rows}
          </NoteBox>
        </>
      }
    >
      {children}
    </PanelSection>
  );
}
