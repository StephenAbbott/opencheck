/**
 * Notes behind one button: what is on screen before and after it is pressed,
 * one note open at a time, "Show all notes", and where focus goes on close.
 */
import { useState } from "react";
import { describe, expect, it } from "vitest";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import { NoteBox, NoteButton, NoteRow, NoteSlot, NotesProvider, ShowAllNotes, useNote } from "./Note";

function Card({ name }: { name: string }) {
  const note = useNote();
  const [slot, setSlot] = useState<HTMLElement | null>(null);
  return (
    <NoteSlot slot={note.open ? slot : null}>
      <NoteButton note={note} about={name}>
        About this source
      </NoteButton>
      <NoteBox note={note} title={name} onSlot={setSlot} after={<NoteRow heading="Date">Today</NoteRow>}>
        <NoteRow heading="What it is">{name} register</NoteRow>
      </NoteBox>
      <NoteRow heading="Values">{name} values</NoteRow>
    </NoteSlot>
  );
}

const button = (name: string) => screen.getByRole("button", { name: `About this source (${name})` });

describe("Note", () => {
  it("opens one note at a time, with a row from deeper in the card in its place", async () => {
    render(
      <NotesProvider>
        <Card name="A" />
        <Card name="B" />
      </NotesProvider>,
    );
    expect(screen.queryByText("A values")).toBeNull();
    await userEvent.click(button("A"));
    expect(button("A")).toHaveAttribute("aria-expanded", "true");
    const box = screen.getByRole("region", { name: "A" });
    expect(box).toHaveAttribute("id", button("A").getAttribute("aria-controls"));
    expect([...box.querySelectorAll("dt")].map((dt) => dt.textContent)).toEqual(["What it is", "Values", "Date"]);

    await userEvent.click(button("B"));
    expect(screen.queryByRole("region", { name: "A" })).toBeNull();
    expect(screen.getByRole("region", { name: "B" })).toBeInTheDocument();
  });

  it("gives focus back to its button when closed from inside", async () => {
    render(<Card name="A" />);
    await userEvent.click(button("A"));
    await userEvent.click(screen.getByRole("button", { name: "Close A" }));
    expect(screen.queryByRole("region")).toBeNull();
    expect(button("A")).toHaveFocus();
  });

  it("opens every note from the switch, and one can still be closed", async () => {
    render(
      <NotesProvider>
        <ShowAllNotes />
        <Card name="A" />
        <Card name="B" />
      </NotesProvider>,
    );
    await userEvent.click(screen.getByRole("switch", { name: "Show all notes" }));
    expect(screen.getAllByRole("region")).toHaveLength(2);
    await userEvent.click(button("A"));
    expect(screen.getAllByRole("region")).toHaveLength(1);
    await userEvent.click(screen.getByRole("switch", { name: "Show all notes" }));
    expect(screen.queryByRole("region")).toBeNull();
  });

  it("is a plain paragraph where there is no card to hold it", () => {
    render(<NoteRow heading="Values">Not added up.</NoteRow>);
    expect(screen.getByText("Not added up.").tagName).toBe("P");
  });
});
