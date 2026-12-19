"""Focused browser regression for Word-to-Sermon-Notes highlighted paste.

Uses the production clipboard and run-model functions in a real contenteditable
element without loading live notes, accounts or the application server.
"""
from pathlib import Path
import os
import shutil
import unittest

try:
    from playwright.sync_api import sync_playwright
except ImportError:
    sync_playwright = None

ROOT = Path(__file__).resolve().parents[1]
BROWSER = os.environ.get('SERMON_NOTES_TEST_BROWSER') or shutil.which('chromium') or shutil.which('google-chrome')


@unittest.skipUnless(sync_playwright, 'Playwright is required')
class WordHighlightPasteTests(unittest.TestCase):
    def test_highlight_paste_and_saved_run_round_trip(self):
        source = (ROOT / 'static/bible_study.js').read_text(encoding='utf-8')
        def section(start, end):
            return source[source.index(start):source.index(end)]
        code = (
            section('    function node(', '    function loadingNotice(')
            + section('    function notesDetectType(', '    // Formatting uses the saved run model')
            + section('    function notesIsWordClipboard(', '    element("NotesFormat").addEventListener("mousedown"')
        )
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(
                headless=True, **({'executable_path': BROWSER} if BROWSER else {})
            )
            try:
                page = browser.new_page()
                page.set_content('<style>#editor{white-space:pre-wrap}#editor p{margin:0 0 10px}</style><div id="editor" contenteditable="true"></div>')
                page.add_script_tag(content=r"""
                    const notesEditor=document.getElementById('editor');
                    const notesFonts=['Calibri','Arial','Times New Roman'];
                    let notesDesktop=true,notesTyping=true;
                    function notesRememberUndo(){}
                    function notesDocument(){return notesBlocksFromDOM(notesEditor)}
                    function notesUpdateHeader(){}
                    function notesMarkChanged(){}
                """ + code)
                page.evaluate(r"""() => {
                    function check(value,message){if(!value)throw Error(message)}
                    const sample='<p class="MsoNormal">Plain <span style="background:yellow;mso-highlight:yellow">Yellow</span> <b><span style="mso-highlight:lime">Green</span></b> <span style="background-color:#0ff">Cyan</span> <span style="background:transparent">Clear</span> <span style="background:rgba(0,0,0,0)">Invisible</span> <span style="mso-highlight:invalid">Invalid</span> <span style="background-color:rgb(255,0,255)"><u>Magenta</u></span> <span style="mso-highlight:YELLOW"><i>*literal*</i></span><img src="bad" onerror="window.pwned=true"><script>window.pwned=true</script></p>';
                    const expect={Yellow:'#ffff00',Green:'#00ff00',Cyan:'#00ffff',Magenta:'#ff00ff','*literal*':'#ffff00'};
                    const text='Plain Yellow Green Cyan Clear Invisible Invalid Magenta *literal*';
                    function verify(blocks){
                        const runs=blocks.flatMap(block=>block.runs);
                        const chars=runs.flatMap(run=>[...run.text].map(char=>({...run,char})));
                        const content=chars.map(c=>c.char).join('').replace(/\u00a0/g,' ');
                        function wordRuns(word){
                            const offset=content.indexOf(word);
                            check(offset>=0,word+' missing: '+content);
                            return chars.slice(offset,offset+word.length);
                        }
                        for(const [word,color] of Object.entries(expect)){
                            check(wordRuns(word).every(run=>run.highlight===color),word+' missing '+color+': '+JSON.stringify(runs));
                        }
                        for(const word of ['Plain','Clear','Invisible','Invalid']){
                            check(wordRuns(word).every(run=>!run.highlight),word+' was highlighted unexpectedly');
                        }
                        check(wordRuns('Green').every(run=>run.bold),'Bold lost');
                        check(wordRuns('Magenta').every(run=>run.underline),'Underline lost');
                        check(wordRuns('*literal*').every(run=>run.italic),'Word punctuation/italic lost');
                    }
                    function paste(html,plain){
                        notesEditor.innerHTML='<p><br></p>';
                        notesEditor.focus();
                        const range=document.createRange();range.selectNodeContents(notesEditor);range.collapse(true);
                        getSelection().removeAllRanges();getSelection().addRange(range);
                        const transfer=new DataTransfer();
                        if(html)transfer.setData('text/html',html);
                        transfer.setData('text/plain',plain);
                        notesEditor.dispatchEvent(new ClipboardEvent('paste',{bubbles:true,cancelable:true,clipboardData:transfer}));
                    }
                    verify(notesClipboardHTML(sample));
                    notesEditor.innerHTML='<span style="background:yellow">Root span</span>';
                    check(notesDocument()[0].runs[0].highlight==='#ffff00','Direct editor child highlight lost');
                    for(const desktop of [true,false]){
                        notesDesktop=desktop;
                        paste(sample,text);
                        check(!notesEditor.querySelector('img,script,[onerror]')&&!window.pwned,'Clipboard markup escaped the sanitizer');
                        verify(notesDocument());
                        // Reopen the saved structured notes in the same renderer.
                        const saved=JSON.parse(JSON.stringify(notesDocument()));
                        notesEditor.replaceChildren(...saved.map(notesBlockDOM));
                        verify(notesDocument());
                    }
                    notesDesktop=true;
                    paste('', '**Bold**');
                    check(notesDocument().flatMap(b=>b.runs).some(r=>r.text==='Bold'&&r.bold),'Plain Markdown paste regressed');
                    notesDesktop=false;
                    paste('<p><b>Unhighlighted</b></p>','Unhighlighted');
                    check(notesEditor.innerText.trim()==='Unhighlighted','Mobile plain paste regressed');

                    // Word's HTML can wrap source text inside and between
                    // formatting spans. Only an explicit BR is a soft break.
                    const wrapped='<p class="MsoNormal" style="margin:0in 0in 6pt"><span>Jesus was actively\n  involved</span>\n    <span style="mso-highlight:yellow">in ministry.</span>\r\n  <b>He did not</b> remain<br>\n  <i>on one line intentionally.</i></p>\n<p class="MsoNormal" style="margin-bottom:0pt">Second paragraph.</p>\n<p class="MsoNormal"><o:p>&nbsp;</o:p></p>\n<p class="MsoNormal">Final paragraph.</p>';
                    const expectedFirst='Jesus was actively involved in ministry. He did not remain\non one line intentionally.';
                    const asText=block=>block.runs.map(run=>run.text).join('');
                    function verifyParagraphs(blocks){
                        check(blocks.length===4,'Unexpected paragraph count: '+JSON.stringify(blocks));
                        check(asText(blocks[0])===expectedFirst,'Source line-wrapping became real line breaks: '+JSON.stringify(blocks[0]));
                        check(asText(blocks[1])==='Second paragraph.','Paragraph boundary lost');
                        check(!asText(blocks[2]).trim(),'Intentional blank paragraph lost');
                        check(asText(blocks[3])==='Final paragraph.','Final paragraph lost');
                    }
                    const parsed=notesClipboardHTML(wrapped);
                    verifyParagraphs(parsed);
                    check(parsed[0].space_after===6&&parsed[1].space_after===0,'Word paragraph spacing lost');
                    check(parsed[0].runs.some(r=>r.highlight==='#ffff00'&&r.text.includes('in ministry.')),'Word highlight lost during whitespace normalization');
                    for(const desktop of [true,false]){
                        notesDesktop=desktop;
                        paste(wrapped,'Jesus was actively\ninvolved in ministry.\nHe did not remain\non one line intentionally.\nSecond paragraph.\n\nFinal paragraph.');
                        verifyParagraphs(notesDocument());
                        const saved=JSON.parse(JSON.stringify(notesDocument()));
                        check(saved[0].space_after===6&&saved[1].space_after===0,'Word spacing did not survive editor paste: '+JSON.stringify(saved));
                        notesEditor.replaceChildren(...saved.map(notesBlockDOM));
                        verifyParagraphs(notesDocument());
                        check(notesDocument()[0].space_after===6&&notesDocument()[1].space_after===0,'Word spacing did not survive reopening notes');
                    }
                    const unhighlighted='<p class="MsoNormal">One continuous\n paragraph.<br>Manual line break.</p>';
                    notesDesktop=false;
                    paste(unhighlighted,'One continuous\nparagraph.\nManual line break.');
                    check(asText(notesDocument()[0])==='One continuous paragraph.\nManual line break.','Touch Word paste used the raw plain-text wrapping');
                    const pre=notesClipboardHTML('<pre>Keep  spaces\nand lines.</pre>');
                    check(asText(pre[0])==='Keep  spaces\nand lines.','Intentional preformatted text was collapsed');
                    const nbsp=notesClipboardHTML('<p>Keep&nbsp;&nbsp;this <span>word</span>.\n</p>');
                    check(asText(nbsp[0])==='Keep\u00a0\u00a0this word.','Nonbreaking spaces lost');
                }""")
            finally:
                browser.close()


if __name__ == '__main__':
    unittest.main()
