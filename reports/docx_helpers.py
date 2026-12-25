# -*- coding: utf-8 -*-
"""报告排版辅助：封面 / 标题样式 / 表格 / 图占位 / 代码块 / 公式 / 目录域 / 页脚页码"""
import re
from docx import Document
from docx.shared import Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_LINE_SPACING
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.enum.section import WD_SECTION
from docx.oxml.ns import qn
from docx.oxml import OxmlElement


def _set_run_font(run, name="宋体", size=12, bold=None, color=None):
    run.font.name = name
    run.font.size = Pt(size)
    if bold is not None:
        run.font.bold = bold
    if color is not None:
        run.font.color.rgb = RGBColor(*color)
    rpr = run._element.get_or_add_rPr()
    rfonts = rpr.find(qn("w:rFonts"))
    if rfonts is None:
        rfonts = OxmlElement("w:rFonts")
        rpr.append(rfonts)
    rfonts.set(qn("w:eastAsia"), name)
    rfonts.set(qn("w:ascii"), "Times New Roman" if name == "宋体" else name)
    rfonts.set(qn("w:hAnsi"), "Times New Roman" if name == "宋体" else name)


def _style_east_asia(style, name):
    el = style.element
    rpr = el.find(qn("w:rPr"))
    if rpr is None:
        rpr = OxmlElement("w:rPr")
        el.append(rpr)
    rfonts = rpr.find(qn("w:rFonts"))
    if rfonts is None:
        rfonts = OxmlElement("w:rFonts")
        rpr.append(rfonts)
    rfonts.set(qn("w:eastAsia"), name)
    rfonts.set(qn("w:ascii"), name)
    rfonts.set(qn("w:hAnsi"), name)


def _shade_cell(cell, color):
    tcPr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), color)
    tcPr.append(shd)


def _shade_paragraph(p, fill="F2F4F7", border_color="BFBFBF"):
    pPr = p._p.get_or_add_pPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:color"), "auto")
    shd.set(qn("w:fill"), fill)
    pPr.append(shd)
    pbdr = OxmlElement("w:pBdr")
    for side in ("top", "left", "bottom", "right"):
        b = OxmlElement(f"w:{side}")
        b.set(qn("w:val"), "single")
        b.set(qn("w:sz"), "4")
        b.set(qn("w:space"), "4")
        b.set(qn("w:color"), border_color)
        pbdr.append(b)
    pPr.append(pbdr)


def _repeat_header(row):
    trPr = row._tr.get_or_add_trPr()
    th = OxmlElement("w:tblHeader")
    th.set(qn("w:val"), "true")
    trPr.append(th)


def _add_page_field(paragraph):
    run = paragraph.add_run()
    fld1 = OxmlElement("w:fldChar"); fld1.set(qn("w:fldCharType"), "begin")
    instr = OxmlElement("w:instrText"); instr.set(qn("xml:space"), "preserve"); instr.text = " PAGE "
    fld2 = OxmlElement("w:fldChar"); fld2.set(qn("w:fldCharType"), "end")
    run._r.append(fld1); run._r.append(instr); run._r.append(fld2)



def _set_three_line_borders(t):
    """三线表：顶线 1.5pt、底线 1.5pt，无左右线、无内部横线/竖线。"""
    tblPr = t._tbl.tblPr
    for el in tblPr.findall(qn("w:tblBorders")):
        tblPr.remove(el)
    borders = OxmlElement("w:tblBorders")
    spec = [("top", "single", "12"), ("left", "none", "0"), ("bottom", "single", "12"),
            ("right", "none", "0"), ("insideH", "none", "0"), ("insideV", "none", "0")]
    for edge, val, sz in spec:
        e = OxmlElement(f"w:{edge}")
        e.set(qn("w:val"), val)
        e.set(qn("w:sz"), sz)
        e.set(qn("w:space"), "0")
        e.set(qn("w:color"), "000000")
        borders.append(e)
    succ = ["w:shd", "w:tblLayout", "w:tblCellMar", "w:tblLook", "w:tblCaption", "w:tblDescription"]
    ref = None
    for child in tblPr:
        if child.tag in [qn(x) for x in succ]:
            ref = child
            break
    if ref is not None:
        ref.addprevious(borders)
    else:
        tblPr.append(borders)


def _set_cell_border(cell, edge="bottom", sz="6"):
    """为单元格设置单边线（用于三线表的表头栏目线 0.75pt）。"""
    tcPr = cell._tc.get_or_add_tcPr()
    tcB = tcPr.find(qn("w:tcBorders"))
    if tcB is None:
        tcB = OxmlElement("w:tcBorders")
        # tcBorders 必须位于 tcW/gridSpan/vMerge/tcBorders/shd 之后、tcMar 等之前；此处单元格仅有 tcW，直接追加
        tcPr.append(tcB)
    e = OxmlElement(f"w:{edge}")
    e.set(qn("w:val"), "single")
    e.set(qn("w:sz"), sz)
    e.set(qn("w:space"), "0")
    e.set(qn("w:color"), "000000")
    tcB.append(e)



def _clear_table_borders(t):
    """封面/个人信息表等非数据表：去掉全部边框，避免与三线表混用。"""
    tblPr = t._tbl.tblPr
    for el in tblPr.findall(qn("w:tblBorders")):
        tblPr.remove(el)
    borders = OxmlElement("w:tblBorders")
    for edge in ("top", "left", "bottom", "right", "insideH", "insideV"):
        e = OxmlElement(f"w:{edge}")
        e.set(qn("w:val"), "none")
        e.set(qn("w:sz"), "0")
        e.set(qn("w:space"), "0")
        e.set(qn("w:color"), "auto")
        borders.append(e)
    succ = ["w:shd", "w:tblLayout", "w:tblCellMar", "w:tblLook", "w:tblCaption", "w:tblDescription"]
    ref = None
    for child in tblPr:
        if child.tag in [qn(x) for x in succ]:
            ref = child
            break
    if ref is not None:
        ref.addprevious(borders)
    else:
        tblPr.append(borders)


class Report:
    def __init__(self):
        self.doc = Document()
        self._setup_page()

    # ---------- setup ----------
    def _setup_page(self):
        doc = self.doc
        sec = doc.sections[0]
        sec.page_width = Cm(21.0)
        sec.page_height = Cm(29.7)
        sec.top_margin = Cm(2.5)
        sec.bottom_margin = Cm(2.5)
        sec.left_margin = Cm(2.8)
        sec.right_margin = Cm(2.6)

        normal = doc.styles["Normal"]
        normal.font.name = "宋体"
        normal.font.size = Pt(12)
        normal.font.color.rgb = RGBColor(0, 0, 0)
        normal.paragraph_format.line_spacing = 1.5
        normal.paragraph_format.space_after = Pt(0)
        normal.paragraph_format.space_before = Pt(0)
        _style_east_asia(normal, "宋体")

        cfg = [("Heading 1", 16, 18, 10), ("Heading 2", 14, 12, 6), ("Heading 3", 12, 8, 4)]
        for name, size, before, after in cfg:
            st = doc.styles[name]
            st.font.name = "黑体"
            st.font.size = Pt(size)
            st.font.bold = True
            st.font.color.rgb = RGBColor(0, 0, 0)
            st.paragraph_format.space_before = Pt(before)
            st.paragraph_format.space_after = Pt(after)
            st.paragraph_format.line_spacing = 1.3
            st.paragraph_format.keep_with_next = True
            _style_east_asia(st, "黑体")

        # 页脚页码
        footer = sec.footer.paragraphs[0]
        footer.alignment = WD_ALIGN_PARAGRAPH.CENTER
        _add_page_field(footer)
        for r in footer.runs:
            r.font.size = Pt(9)

    # ---------- primitives ----------
    def p(self, text, indent=True, size=12, bold=False, align=None, space_after=0):
        para = self.doc.add_paragraph()
        if indent:
            para.paragraph_format.first_line_indent = Pt(size * 2)
        if align == "center":
            para.alignment = WD_ALIGN_PARAGRAPH.CENTER
        elif align == "right":
            para.alignment = WD_ALIGN_PARAGRAPH.RIGHT
        para.paragraph_format.space_after = Pt(space_after)
        # 行内 LaTeX 公式 $...$ 使用 Cambria Math 字体，其余正文用宋体
        for part in re.split(r"(\$[^$]+\$)", text):
            if not part:
                continue
            is_math = part.startswith("$") and part.endswith("$") and len(part) > 2
            run = para.add_run(part[1:-1] if is_math else part)
            _set_run_font(run, "Cambria Math" if is_math else "宋体", size, bold)
        return para

    def formula(self, latex, size=11):
        """独立显示公式：居中排版标准 LaTeX 表达式（不含 $$ 定界符）。"""
        para = self.doc.add_paragraph()
        para.alignment = WD_ALIGN_PARAGRAPH.CENTER
        para.paragraph_format.space_before = Pt(4)
        para.paragraph_format.space_after = Pt(6)
        run = para.add_run("$$" + latex + "$$")
        _set_run_font(run, "Cambria Math", size, False)
        return para

    def h1(self, text):
        para = self.doc.add_heading(level=1)
        run = para.add_run(text)
        _set_run_font(run, "黑体", 16, True, (0, 0, 0))
        return para

    def h2(self, text):
        para = self.doc.add_heading(level=2)
        run = para.add_run(text)
        _set_run_font(run, "黑体", 14, True, (0, 0, 0))
        return para

    def h3(self, text):
        para = self.doc.add_heading(level=3)
        run = para.add_run(text)
        _set_run_font(run, "黑体", 12, True, (0, 0, 0))
        return para

    def page_break(self):
        self.doc.add_page_break()

    def table(self, caption, headers, rows, font_size=9, col_align=None, first_col_center=False):
        cap = self.doc.add_paragraph()
        cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        cap.paragraph_format.space_before = Pt(6)
        cap.paragraph_format.space_after = Pt(3)
        cap.paragraph_format.keep_with_next = True
        cap.paragraph_format.first_line_indent = Pt(0)
        r = cap.add_run(caption)
        _set_run_font(r, "宋体", 10.5, True)

        t = self.doc.add_table(rows=1 + len(rows), cols=len(headers))
        t.alignment = WD_TABLE_ALIGNMENT.CENTER
        t.autofit = True

        def fill(cell, text, bold=False, center=False):
            cell.text = ""
            cp = cell.paragraphs[0]
            cp.paragraph_format.line_spacing = 1.0
            cp.paragraph_format.space_after = Pt(0)
            cp.paragraph_format.space_before = Pt(0)
            cp.paragraph_format.first_line_indent = Pt(0)
            if center:
                cp.alignment = WD_ALIGN_PARAGRAPH.CENTER
            rr = cp.add_run(str(text))
            _set_run_font(rr, "宋体", font_size, bold)

        hdr = t.rows[0]
        _repeat_header(hdr)
        for i, h in enumerate(headers):
            c = hdr.cells[i]
            fill(c, h, bold=True, center=True)

        for ri, row in enumerate(rows):
            for ci, val in enumerate(row):
                c = t.rows[ri + 1].cells[ci]
                center = (col_align[ci] == "c") if col_align else (ci == 0 or first_col_center)
                fill(c, val, bold=False, center=center)

        # 三线表：顶/底线 + 表头栏目线；无竖线、无内部横线、无底纹
        _set_three_line_borders(t)
        for c in hdr.cells:
            _set_cell_border(c, "bottom", "6")
        # 表格后留白
        sp = self.doc.add_paragraph()
        sp.paragraph_format.space_after = Pt(0)
        sp.paragraph_format.space_before = Pt(0)
        sp.paragraph_format.line_spacing = 0.6
        sr = sp.add_run("")
        sr.font.size = Pt(3)
        return t

    def code(self, caption, code_text):
        cap = self.doc.add_paragraph()
        cap.paragraph_format.space_before = Pt(4)
        cap.paragraph_format.space_after = Pt(1)
        cap.paragraph_format.keep_with_next = True
        cap.paragraph_format.first_line_indent = Pt(0)
        r = cap.add_run(caption)
        _set_run_font(r, "宋体", 10.5, True)
        for line in code_text.split("\n"):
            para = self.doc.add_paragraph()
            para.paragraph_format.first_line_indent = Pt(0)
            para.paragraph_format.left_indent = Cm(0.25)
            para.paragraph_format.line_spacing = 1.0
            para.paragraph_format.space_after = Pt(0)
            para.paragraph_format.space_before = Pt(0)
            run = para.add_run(line if line else " ")
            _set_run_font(run, "Consolas", 8.5, False, (0x1F, 0x1F, 0x1F))
            _shade_paragraph(para, "F4F5F7", "D0D5DD")
        # 代码块后小间距
        sp = self.doc.add_paragraph()
        sp.paragraph_format.space_after = Pt(0)
        sp.paragraph_format.line_spacing = 1.0
        sr = sp.add_run("")
        sr.font.size = Pt(4)

    def figure(self, number, title, hint):
        ph = self.doc.add_paragraph()
        ph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        ph.paragraph_format.first_line_indent = Pt(0)
        ph.paragraph_format.space_before = Pt(6)
        ph.paragraph_format.space_after = Pt(2)
        ph.paragraph_format.keep_with_next = True
        r1 = ph.add_run(f"【截图占位 · 图{number}】")
        _set_run_font(r1, "宋体", 10.5, True, (0x59, 0x59, 0x59))
        r2 = ph.add_run("\n" + hint + "\n（请删除本段文字，在此处插入截图并保留下方图题）")
        _set_run_font(r2, "宋体", 9.5, False, (0x66, 0x66, 0x66))
        _shade_paragraph(ph, "FAFAFA", "A6A6A6")

        cap = self.doc.add_paragraph()
        cap.alignment = WD_ALIGN_PARAGRAPH.CENTER
        cap.paragraph_format.space_after = Pt(6)
        cr = cap.add_run(f"图{number}　{title}")
        _set_run_font(cr, "宋体", 10.5, True)

    def toc(self):
        para = self.doc.add_paragraph()
        para.paragraph_format.first_line_indent = Pt(0)
        run = para.add_run()
        fld_begin = OxmlElement("w:fldChar"); fld_begin.set(qn("w:fldCharType"), "begin")
        instr = OxmlElement("w:instrText"); instr.set(qn("xml:space"), "preserve")
        instr.text = 'TOC \\o "1-3" \\h \\z \\u'
        fld_sep = OxmlElement("w:fldChar"); fld_sep.set(qn("w:fldCharType"), "separate")
        t = OxmlElement("w:t"); t.text = "（请在 Word 中右键此处，选择“更新域”中的“更新整个目录”生成目录）"
        fld_end = OxmlElement("w:fldChar"); fld_end.set(qn("w:fldCharType"), "end")
        for el in (fld_begin, instr, fld_sep, t, fld_end):
            run._r.append(el)
        for rr in para.runs:
            rr.font.size = Pt(10.5)

    def save(self, path):
        # 非数据表（封面、附录 C 个人信息表）去边框；数据表已在 table() 中设为三线表
        for t in self.doc.tables:
            if t._tbl.tblPr.find(qn("w:tblBorders")) is None:
                _clear_table_borders(t)
        # 打开文档时提示更新目录/页码等域
        try:
            st = self.doc.settings.element
            if st.find(qn("w:updateFields")) is None:
                uf = OxmlElement("w:updateFields")
                uf.set(qn("w:val"), "true")
                st.append(uf)
        except Exception:
            pass
        self.doc.save(path)
