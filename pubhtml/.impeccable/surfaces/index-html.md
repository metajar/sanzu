---
version: 1
slug: "index-html"
primary_target: "index.html"
related_targets: []
---

# Surface: Sanzu documentation site (pubhtml/, every page)

Mode: Read. Audience: newcomers who know what a router is but not NetFlow/Kafka/ClickHouse; operators who need reference answers fast. Job: understand how Sanzu works, run it, operate it. Constraints: static HTML/CSS/JS, no external requests, readable with JS off, light and dark, mobile.

Decision: unattended run (owner instruction "never ask the user"); no decision page was served. The roll assigned candidate 4 of the lead's grounded list and it was built as assigned. Grounded list by resonance: 1 rail route diagram / station numbering, 2 hydrographic river chart, 3 RFC/IETF document tradition, 4 process flow sheet of a water-treatment works (whiteprint/blueprint engineering drawing), 5 Bell System Practices manual, 6 data-centre cable labelling, 7 ukiyo-e river print (literal rut). Challenger verdicts: emission-line rail declined (kept: state carried by line form, not hue alone); cutting-bench rail declined (kept: one ink committed across the frame); brick instructions declined on audience, strong on clarity (kept: the current step bright, the rest ghosted); quote grammar declined (kept: every zone labelled with its literal name); bitmap specimen declined (kept: one form repeated at several scales); noir one-sheet declined (kept: a ruled billing block locked at the foot).

## Direction contract

THESIS: Every page is a sheet of one engineering drawing set for a flow-treatment works: a flow enters at the intake and crosses the plant stage by stage. Refuses the generic dark dev-docs template with a gradient hero and card grid.

OWN-WORLD: Whiteprint in light (cool white sheet, navy #0b2540 ink, hairline rules), blueprint in dark (navy ground, pale line ink). The logo's three river colours are stream colours, used only on process lines. Barlow Semi Condensed for drawing lettering (titles, title-block cells, labels); Public Sans for reading. Diamond stream tags, title blocks, ruled tables.

STORY: The reader learns what Sanzu is and the shape of the plant on the index sheet, follows the Learn sheets in order, then runs the Docker stack, then keeps Operate and Reference open as the manual.

FIRST VIEWPORT: Navy masthead band with logo, search, GitHub link, theme toggle; left rail is the sheet index drawn as a process line with a filled node at the current sheet; the page opens with a ruled title block (title, lead, section, sheet n of m, revision 0.1.0, source file); on Home, the plant diagram with stream tags 1-6 sits directly under the title block and the index of sheets follows.

FORM: process flow sheet, position 4 of 7, seed: 4de3573befa6f8b1.

Raises: line form carries state (emission-line rail); navy committed across masthead and rail (cutting bench); current hop bright, others ghosted in pipeline diagrams (brick instructions); title block names the literal source file (quote grammar); pipeline mark at three scales: masthead mark, home diagram, footer (bitmap specimen); ruled billing block footer with prev/next, source, revision (noir one-sheet).

FINISH: unreviewed and undocumented is unfinished; this build ends with the finish review, the verdict, DESIGN.md, and every shipping raster carrying its provenance
