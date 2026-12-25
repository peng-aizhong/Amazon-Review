# -*- coding: utf-8 -*-
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from docx_helpers import Report
import content_front, content_ch2, content_ch3, content_ch4
import content_ch5, content_ch6, content_ch7, content_ch8, content_back


def main(out):
    r = Report()
    content_front.write(r)
    content_ch2.write(r)
    content_ch3.write(r)
    content_ch4.write(r)
    content_ch5.write(r)
    content_ch6.write(r)
    content_ch7.write(r)
    content_ch8.write(r)
    content_back.write(r)
    r.save(out)
    print("saved:", out, os.path.getsize(out), "bytes")


if __name__ == "__main__":
    out = sys.argv[1] if len(sys.argv) > 1 else r"D:/AmazonReviews/reports/大数据项目工程实践报告.docx"
    main(out)
