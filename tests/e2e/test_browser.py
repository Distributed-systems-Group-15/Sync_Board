"""The whiteboard page in a real (headless) Chrome against a live cluster."""

import asyncio
import unittest

from ..integration.harness import ClusterTest, rect
from .chrome import Chrome, find_chrome


@unittest.skipUnless(find_chrome(), "Chrome is not installed (set CHROME=/path/to/chrome)")
class BrowserTest(ClusterTest):
    @classmethod
    def setUpClass(cls):
        cls.chrome = Chrome()

    @classmethod
    def tearDownClass(cls):
        cls.chrome.close()

    async def page(self, node_id, board="main"):
        page = await self.chrome.open(f"{self.url(node_id)}/?board={board}")
        self.addAsyncCleanup(page.close)
        await page.wait_for("document.getElementById('connState').textContent === 'connected'", what="connected")
        return page

    def strokes(self, node_id="n1", board="main"):
        return [o for o in self.objects(node_id, board) if o["type"] == "stroke"]

    async def settled(self, page):
        await page.wait_for("document.getElementById('connPending').textContent === '0'", what="no pending ops")
        await self.converged()


class Drawing(BrowserTest):
    async def test_page_loads_and_connects_to_its_own_node(self):
        page = await self.page("n2")
        self.assertEqual(await page.text("connNode"), "n2")
        self.assertEqual(await page.text("boardName"), "main")
        await page.wait_for("document.getElementById('connTerm').textContent !== '-'", what="a status push")
        self.assertIn(await page.text("connRole"), ("leader", "follower"))
        self.assertEqual(await page.text("connMembers"), "n1, n2, n3")
        await page.wait_for("document.querySelectorAll('#users li').length === 1")
        self.assertIn("(you)", await page.js("document.querySelector('#users li').textContent"))
        self.assertEqual(page.errors, [])

    async def test_pen_stroke_reaches_every_node_and_the_other_browser(self):
        alice = await self.page("n1")
        bob = await self.page("n3")
        await alice.drag([(100, 100), (150, 120), (200, 180), (260, 200)])
        await self.settled(alice)

        for node_id in self.nodes:
            (stroke,) = self.strokes(node_id)
            self.assertEqual(stroke["points"][0], [100, 100])
            self.assertEqual(stroke["points"][-1], [260, 200])
            self.assertEqual((stroke["color"], stroke["width"]), ("#1f2937", 3))
        await bob.wait_for("true")
        await asyncio.sleep(0.3)
        self.assertTrue(await bob.ink_at(150, 120), "bob sees alice's stroke")
        self.assertFalse(await bob.ink_at(500, 400))
        await bob.wait_for("document.querySelectorAll('#users li').length === 2", what="both users online")
        self.assertEqual(alice.errors + bob.errors, [])

    async def test_shapes_text_select_delete_undo_redo(self):
        page = await self.page("n1")
        await page.click_element('[data-tool="rect"]')
        await page.drag([(300, 100), (380, 160)])
        await page.click_element('[data-tool="ellipse"]')
        await page.drag([(100, 300), (200, 360)])
        await page.click_element('[data-tool="arrow"]')
        await page.drag([(400, 300), (500, 350)])
        await page.click_element('[data-tool="text"]')
        await page.click(600, 100)
        await page.wait_for("document.activeElement.id === 'textInput'")
        await page.type("hello raft")
        await page.press("Enter", key_code=13)
        await self.settled(page)

        objs = {o["type"]: o for o in self.objects("n2")}
        self.assertEqual(sorted(objs), ["arrow", "ellipse", "rect", "text"])
        self.assertEqual((objs["rect"]["x"], objs["rect"]["y"], objs["rect"]["w"], objs["rect"]["h"]), (300, 100, 80, 60))
        self.assertEqual((objs["arrow"]["x1"], objs["arrow"]["x2"]), (400, 500))
        self.assertEqual((objs["text"]["text"], objs["text"]["size"], objs["text"]["bold"]), ("hello raft", 24, False))

        # select the rectangle by its outline, move it, then delete it
        await page.click_element('[data-tool="select"]')
        await page.drag([(300, 130), (320, 150), (350, 180)])
        await self.settled(page)
        moved = next(o for o in self.objects("n3") if o["type"] == "rect")
        self.assertEqual((moved["x"], moved["y"]), (350, 150))
        await page.click_element("#delete")
        await self.settled(page)
        self.assertNotIn("rect", [o["type"] for o in self.objects("n3")])

        await page.click_element("#undo")
        await self.settled(page)
        self.assertIn("rect", [o["type"] for o in self.objects("n3")])
        await page.click_element("#redo")
        await self.settled(page)
        self.assertNotIn("rect", [o["type"] for o in self.objects("n3")])
        self.assertEqual(page.errors, [])

    async def test_eraser_and_clear_with_undo(self):
        page = await self.page("n1")
        await page.drag([(100, 100), (200, 100)])
        await page.drag([(100, 200), (200, 200)])
        await self.settled(page)
        await page.click_element('[data-tool="eraser"]')
        await page.drag([(150, 80), (150, 100), (150, 120)])
        await self.settled(page)
        self.assertEqual([s["points"][0] for s in self.strokes("n2")], [[100, 200]])

        await page.js("window.confirm = () => true")
        await page.click_element("#clear")
        await self.settled(page)
        self.assertEqual(self.objects("n2"), [])
        await page.click_element("#undo")
        await self.settled(page)
        self.assertEqual(len(self.strokes("n2")), 1)
        self.assertEqual(page.errors, [])

    async def test_boards_are_separate_pages(self):
        main = await self.page("n1")
        other = await self.page("n1", board="plans")
        await other.drag([(100, 100), (200, 200)])
        await self.settled(other)
        self.assertEqual(len(self.strokes("n2", "plans")), 1)
        self.assertEqual(self.strokes("n2", "main"), [])
        await asyncio.sleep(0.2)
        self.assertFalse(await main.ink_at(150, 150))


class Trouble(BrowserTest):
    async def test_page_moves_to_another_node_when_its_node_dies(self):
        victim = self.followers()[0]
        page = await self.page(victim)
        await page.drag([(100, 100), (200, 100)])
        await self.settled(page)

        await self.stop(victim)
        await page.wait_for(f"document.getElementById('connState').textContent === 'connected' && "
                            f"document.getElementById('connNode').textContent !== {victim!r}", timeout=15,
                            what="failover to another node")
        self.assertTrue(await page.ink_at(150, 100), "the board is still there after the snapshot")
        await page.drag([(100, 300), (200, 300)])
        await page.wait_for("document.getElementById('connPending').textContent === '0'")
        await self.converged()
        self.assertEqual(len(self.strokes(self.followers()[0])), 2)

    async def test_drawing_while_there_is_no_majority_is_committed_later(self):
        f1, f2 = self.followers()
        leader = await self.leader()
        page = await self.page(f1)
        await self.stop(leader)
        await self.stop(f2)
        await page.drag([(100, 100), (200, 150)])
        await asyncio.sleep(0.5)
        self.assertEqual(await page.text("connPending"), "1")
        self.assertTrue(await page.ink_at(150, 125), "shown at once, before it is committed")
        self.assertEqual(self.strokes(f1), [])

        await self.start(f2)
        await page.wait_for("document.getElementById('connPending').textContent === '0'", timeout=15)
        self.assertEqual(len(self.strokes(f1)), 1)

    async def test_page_leaves_a_node_that_was_removed(self):
        leader = await self.leader()
        victim = self.followers()[0]
        page = await self.page(victim)
        await self.http(leader, f"/api/cluster/remove?node={victim}", "POST")
        await page.wait_for(f"document.getElementById('connState').textContent === 'connected' && "
                            f"document.getElementById('connNode').textContent !== {victim!r}", timeout=15,
                            what="the page to move to a member")

    async def test_object_the_page_cannot_draw_does_not_break_the_rest(self):
        page = await self.page("n1")
        await page.drag([(100, 100), (200, 100)])
        await self.settled(page)
        # something an old or broken client might have left in the log
        leader = self.nodes[await self.leader()]
        leader.raft.propose_command({"op_id": "poison", "kind": "add", "board": "main",
                                     "object": {"id": "bad", "type": "stroke", "points": [], "width": 3}})
        await self.converged()
        await page.drag([(100, 300), (200, 300)])
        await self.settled(page)
        self.assertTrue(await page.ink_at(150, 100))
        self.assertTrue(await page.ink_at(150, 300), "objects after the broken one are still drawn")

    async def test_dashboard(self):
        page = await self.chrome.open(f"{self.url('n1')}/dashboard")
        self.addAsyncCleanup(page.close)
        await page.wait_for("document.querySelectorAll('.card').length === 3", what="one card per node")
        await page.wait_for("document.getElementById('sConsistent').textContent.startsWith('identical')")
        self.assertEqual(await page.text("sLeader"), await self.leader())
        self.assertEqual(await page.text("sUp"), "3 / 3")
        self.assertEqual(await page.js("document.querySelectorAll('.card.leader').length"), 1)
        self.assertEqual(await page.js("document.querySelectorAll('.card button').length"), 2)
        self.assertEqual(page.errors, [])


if __name__ == "__main__":
    unittest.main()
