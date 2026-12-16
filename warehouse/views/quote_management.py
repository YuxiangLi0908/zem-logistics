import os
import math
import random
import re
import string
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from io import BytesIO
from typing import Any
from typing import Dict, List, Any, Tuple, Union


import pandas as pd
from django.contrib.auth.decorators import login_required
from django.db import models, transaction
from django.forms import formset_factory
from django.http import HttpRequest, HttpResponse
from django.shortcuts import render
from django.utils.decorators import method_decorator
from django.views import View
from openpyxl import load_workbook
from simple_history.utils import bulk_create_with_history

from warehouse.forms.order_form import OrderForm
from warehouse.forms.quote_form import QuoteForm
from warehouse.forms.upload_file import UploadFileForm
from warehouse.models.fee_detail import FeeDetail
from warehouse.models.order import Order
from warehouse.models.quotation_master import QuotationMaster
from warehouse.models.quote import Quote


@method_decorator(login_required(login_url="login"), name="dispatch")
class QuoteManagement(View):
    template_create = "quote/quote_creation.html"
    template_update = "quote/quote_list.html"
    template_edit = "quote/quote_edit.html"
    template_quote_master = "accounting/quote_master.html"
    template_receivable_quote_detail = "accounting/receivable_quote_detail.html"
    template_dropship_quote_detail = "accounting/dropship_quote_detail.html"
    template_payable_quote_master = "accounting/payable_quote_master.html"

    def get(self, request: HttpRequest) -> HttpResponse:
        step = request.GET.get("step")
        if step == "new":
            return render(
                request, self.template_create, self.handle_new_quote_get(request)
            )
        elif step == "history":
            return render(
                request, self.template_update, self.handle_history_quote_get(request)
            )
        elif step == "edit":
            return render(request, self.template_edit, self.handle_edit_get(request))
        elif step == "quote_master":
            template, context = self.handle_quote_master_get(request)
            return render(request, template, context)
        elif step == "payable_quote_master":
            template, context = self.handle_payable_quote_master_get(request)
            return render(request, template, context)
        elif step == "receivable_quote_detail":
            context = self.handle_quote_detail_get(request)
            quote = context.get("quote")
            if quote and "一件代发" in (quote.filename or ""):
                return render(request, self.template_dropship_quote_detail, context)
            return render(request, self.template_receivable_quote_detail, context)
        context = {}
        return render(request, self.template_create, context)

    def post(self, request: HttpRequest) -> HttpResponse:
        step = request.POST.get("step")
        if step == "create":
            return render(
                request, self.template_create, self.handle_create_post(request)
            )
        elif step == "export_single_quote_excel":
            return self.handle_single_excel_export(request)
        elif step == "search":
            return render(
                request, self.template_update, self.handle_quote_search_post(request)
            )
        elif step == "update":
            return render(
                request, self.template_update, self.handle_update_post(request)
            )
        elif step == "upload_quote_excel":
            try:
                with transaction.atomic():
                    template, context = self.handle_upload_quote_post(request)
            except ValueError as exc:
                template, context = self.handle_quote_master_get(request)
                context["quote_upload_error"] = str(exc)
            return render(request, template, context)
        
        elif step == "upload_payable_quote_excel":
            template, context = self.handle_upload_payable_quote_post(request)
            return render(request, template, context)
        elif step == "delete_quote":
            qid = request.POST.get("qid")
            if qid:
                quote = QuotationMaster.objects.get(id=qid)
                # 同时删除关联的费用明细
                FeeDetail.objects.filter(quotation_id=quote).delete()
                quote.delete()
            # 重定向回到报价表管理页面
            template, context = self.handle_quote_master_get(request)
            return render(request, template, context)

    def handle_payable_quote_master_get(self, request: HttpRequest) -> dict[str, Any]:
        # 查询历史版本
        quotes = QuotationMaster.objects.filter(quote_type="payable")
        context = {"order_form": OrderForm(), "quotes": quotes}
        return self.template_payable_quote_master, context

    def handle_quote_master_get(self, request: HttpRequest) -> dict[str, Any]:
        # 查询历史版本
        quotes = QuotationMaster.objects.filter(quote_type="receivable").order_by("-id")
        context = {"order_form": OrderForm(), "quotes": quotes}
        return self.template_quote_master, context

    def process_preport_sheet(self, df, file, quote):
        # 从A列，先看下哪些单元格满足：是合并单元格且包含‘提拆’两个字，这种都是仓库的提拆费，因为不确定未来会增减仓库，所以这个是动态的
        file.seek(0)
        file_content = file.read()
        wb = load_workbook(filename=BytesIO(file_content))
        ws = wb["码头费用说明"]
        merge_range = []
        merged_cells = ws.merged_cells.ranges
        for merged_cell in merged_cells:
            if (
                merged_cell.min_col == 1 and merged_cell.max_col == 1
            ):  # 只处理 A 列的合并单元格
                cell_value = ws.cell(row=merged_cell.min_row, column=1).value
                if cell_value and "提拆" in str(cell_value):
                    # 记录合并单元格的范围
                    merge_range.append(
                        (
                            f"A{merged_cell.min_row}-A{merged_cell.max_row}",
                            merged_cell.min_row,
                            merged_cell.max_row,
                        )
                    )
        # 之后，就开始将‘码头费用说明’sheet表存到数据库，其中仓库的提拆打托费的存储方式是'warehouse':{'20':x,'40':x,'45':x}，剩下的都是字段和费用一一对应的
        result = {}
        max_row = 0  # 这个是记一下表示仓库的提拆费用的最后一行是多少
        for cell_range, start_row, end_row in merge_range:
            max_row = max(max_row, end_row)
            A_fee = df.iloc[start_row - 2, 0]  # 获取A列包含仓库的单元格值
            match = re.match(r"[a-zA-Z]+", A_fee)
            warehouse = match.group()  # 只提取其中的仓库名
            container_dict = {}
            for row in range(start_row - 2, end_row - 1):
                b_value = df.iloc[row, 1]
                b_value = re.findall(r"\d+", b_value)[0]
                c_value = df.iloc[row, 2]
                container_dict[b_value] = c_value
            result[warehouse] = container_dict
        chassis = df.iloc[max_row - 1, 1]
        if pd.isna(chassis) or chassis == '' or chassis is None:
            max_row = max_row + 1
            if max_row < len(df):  
                chassis = df.iloc[max_row - 1, 1]
            else:
                raise ValueError('缺少拆柜费')
        variable = re.findall(r"[\u4e00-\u9fff]+", chassis)[0]
        result[variable] = (
            "$" + str(df.iloc[max_row - 1, 2]) + "/" + df.iloc[max_row - 1, 3]
        )
        remaining_data = df.iloc[max_row:]
        for row in remaining_data.itertuples(index=False):
            if pd.isnull(row[0]):  # 表示是提柜杂费，因为提柜杂费之外的，没有价格提示
                if not pd.isna(row[2]) and not pd.isna(
                    row[3]
                ):  # 如果C列D列有费用，再加入
                    if (
                        "/" in row[1]
                    ):  # 没有/表示这个收费项目没有中文名和英文名，只有一个名，就不需要提取其中的中文内容
                        variable = re.findall(r"[\u4e00-\u9fff]+", row[1])[0]  # 键
                        if "/" in str(row[2]):
                            result[variable] = row[
                                4
                            ]  # C列有/说明，这个价格不是固定的，要看E列的说明
                        else:
                            result[variable] = "$" + str(row[2]) + "/" + row[3]
                    else:
                        if "/" in str(row[2]):
                            result[variable] = row[4]
                        else:
                            result[row[1]] = "$" + str(row[2]) + "/" + row[3]
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "preport",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    # def process_warehouse_sheet(self, df, file, quote):  #这是库内费用ABC为第一列，D为第二列，E-H为第三列时的方法
    #     # 库内操作表没有合并的问题，一行一行读就行
    #     result = {}
    #     for index, row in df.iterrows():
    #         if index == 0:
    #             continue
    #         else:
    #             print(row.iloc[0],row.iloc[3],row.iloc[4])
    #             if "激活" in row.iloc[0]:  # 激活那条报价和其他条位置不一样
    #                 result[row.iloc[0]] = row.iloc[4]
    #             else:
    #                 result[row.iloc[0]] = row.iloc[3]
    #     # 创建 FeeDetail 记录
    #     fee_detail_data = {
    #         "quotation_id": quote,
    #         "fee_detail_id": str(uuid.uuid4())[:4].upper(),
    #         "fee_type": "warehouse",
    #         "details": result,
    #     }

    #     fee_detail = FeeDetail(**fee_detail_data)
    #     print(fee_detail)
    #     fee_detail.save()
    def process_warehouse_sheet(self, df, file, quote):
        result = {}

        # 检查列数是否足够（现在只有ABC三列，索引0-2）
        if len(df.columns) < 3:
            raise ValueError("上传的表格需要至少包含ABC三列数据")

        # 预先计算列索引（ABC三列）
        col_a_idx = 0  # A列索引（项目名称/标识）
        col_b_idx = 1  # B列索引（常规价格）
        col_c_idx = 2  # C列索引（激活价格）

        for index, row in df.iterrows():
            if index == 0:  # 跳过表头
                continue

            # 获取当前行数据（只取ABC三列）
            project_name = str(row.iloc[col_a_idx]).strip()  # A列
            normal_price = row.iloc[col_b_idx]  # B列
            active_price = row.iloc[col_c_idx]  # C列

            # 空值处理（如果单元格可能为空）
            normal_price = 0 if pd.isna(normal_price) else normal_price
            active_price = 0 if pd.isna(active_price) else active_price

            if "激活" in project_name:
                result[project_name] = active_price  # 使用C列值
            else:
                result[project_name] = normal_price  # 使用B列值

        # 创建并保存记录
        fee_detail = FeeDetail(
            quotation_id=quote,
            fee_detail_id=str(uuid.uuid4())[:4].upper(),
            fee_type="warehouse",
            details=result,
        )
        fee_detail.save()

    def process_dropship_sheet(self, df, quote):
        preport_result = {}
        warehouse_result = {}

        current_fee_type = ""
        current_formula = ""

        for index, row in df.iterrows():
            cols = []
            for i in range(len(df.columns)):
                cols.append(str(row.iloc[i]).strip() if not pd.isna(row.iloc[i]) else "")

            fee_type_raw = ""
            description = ""
            rate_str = ""
            condition = ""
            unit = ""
            formula = ""

            for i in range(len(cols)):
                if cols[i] == "提拆":
                    fee_type_raw = "提拆"
                    current_fee_type = "提拆"
                    if i + 1 < len(cols):
                        description = cols[i + 1]
                    if i + 2 < len(cols):
                        rate_str = str(cols[i + 2]) if cols[i + 2] else ""
                    if i + 3 < len(cols):
                        condition = cols[i + 3]
                    if i + 4 < len(cols):
                        unit = cols[i + 4]
                    if len(cols) > 6:
                        row_formula = cols[6] if cols[6] else ""
                        if row_formula:
                            current_formula = row_formula
                        formula = current_formula
                    break
                elif cols[i] == "库内":
                    fee_type_raw = "库内"
                    current_fee_type = "库内"
                    if i + 1 < len(cols):
                        description = cols[i + 1]
                    if i + 2 < len(cols):
                        rate_str = str(cols[i + 2]) if cols[i + 2] else ""
                    if i + 3 < len(cols):
                        condition = cols[i + 3]
                    if i + 4 < len(cols):
                        unit = cols[i + 4]
                    if len(cols) > 6:
                        row_formula = cols[6] if cols[6] else ""
                        if row_formula:
                            current_formula = row_formula
                        formula = current_formula
                    break
                elif current_fee_type and cols[i] and cols[i] not in ["提拆", "库内"]:
                    fee_type_raw = current_fee_type
                    description = cols[i]
                    if i + 1 < len(cols):
                        rate_str = str(cols[i + 1]) if cols[i + 1] else ""
                    if i + 2 < len(cols):
                        condition = cols[i + 2]
                    if i + 3 < len(cols):
                        unit = cols[i + 3]
                    if len(cols) > 6:
                        row_formula = cols[6] if cols[6] else ""
                        if row_formula:
                            current_formula = row_formula
                        formula = current_formula
                    else:
                        formula = current_formula
                    break

            if not current_fee_type or not description:
                continue

            fee_type = "preport" if current_fee_type == "提拆" else ("warehouse" if current_fee_type == "库内" else "")
            if not fee_type:
                continue

            # 使用 description + condition 作为复合键，避免同名但不同条件的费用被覆盖
            fee_code = f"{description}({condition})" if condition else description

            rate = float(rate_str.replace('$', '').strip()) if rate_str.replace('$', '').strip() else 0

            item_data = {
                "description": description,
                "rate": rate,
                "unit": unit,
                "formula": formula,
                "condition": condition,
            }

            if fee_type == "preport":
                preport_result[fee_code] = item_data
            elif fee_type == "warehouse":
                warehouse_result[fee_code] = item_data

        if preport_result:
            fee_detail = FeeDetail(
                quotation_id=quote,
                fee_detail_id=str(uuid.uuid4())[:4].upper(),
                fee_type="preport",
                warehouse="",
                details=preport_result,
            )
            fee_detail.save()
            print(f"Created preport FeeDetail: {fee_detail.id}")

        if warehouse_result:
            fee_detail = FeeDetail(
                quotation_id=quote,
                fee_detail_id=str(uuid.uuid4())[:4].upper(),
                fee_type="warehouse",
                warehouse="",
                details=warehouse_result,
            )
            fee_detail.save()
            print(f"Created warehouse FeeDetail: {fee_detail.id}")

    def process_nj_local_sheet(self, df, file, quote):
        # NJ本地派送也没有合并的问题，一行一行读
        result = {}
        # 从第一行的标题判断是哪一列开始出现邮编的
        zipcode_col_index = None
        for col_idx, col_name in enumerate(df.columns[:10]):
            if "zipcode" in col_name.lower():  # 检查列名
                zipcode_col_index = col_idx
                break
        for index, row in df.iloc[1:].iterrows():
            if (
                not pd.isnull(row.iloc[1])
                and not pd.isnull(row.iloc[2])
                and not pd.isnull(row.iloc[3])
            ):
                # zipcodes = row.iloc[5:].dropna().tolist()
                zipcodes = list(
                    map(int, row.iloc[zipcode_col_index:].dropna().tolist())
                )
                result[index] = {
                    "zipcodes": zipcodes,
                    "prices": [row.iloc[1], row.iloc[2], row.iloc[3]],
                }
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "NJ_LOCAL",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_nj_amazon_sheet(self, df, file, quote):
        result_amazon_dict = defaultdict(set)
        result_walmart_dict = defaultdict(set)
        niche_warehouse = set()
        flag_walmart = 0
        for index, row in df.iloc[1:].iterrows():
            cell_value = str(row.iloc[3])
            if pd.notna(row.iloc[3]) and "冷门仓点" in cell_value:
                niche_warehouse.add(row.iloc[0])
            if not flag_walmart and "walmart" in str(row.iloc[0]).strip().lower():
                flag_walmart = True
                continue
            if pd.notna(row.iloc[0]) and pd.notna(row.iloc[2]):
                if flag_walmart:
                    result_walmart_dict[row.iloc[2]].add(row.iloc[0])
                else:
                    result_amazon_dict[row.iloc[2]].add(row.iloc[0])
        result = {
            "NJ_WALMART": {
                k: self.extract_locations(list(v))
                for k, v in result_walmart_dict.items()
            },
            "NJ_AMAZON": {
                k: self.extract_locations(list(v))
                for k, v in result_amazon_dict.items()
            },
        }
        niche_warehouse = self.extract_locations(niche_warehouse)

        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "NJ_PUBLIC",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    # 这个表格要求两个价格列不能出现别的内容，只有价格，每个价格组之间有至少一个空行
    def _find_combina_cols(self, df):
        cols = {}
        keywords = {
            "price_40": "40HQ",
            "price_45": "45HQ",
            "no_cross": "是否不能超区",
            "warehouse_limit": "基础仓点上限",
            "extra_per": "每超一仓加收",
            "remark": "备注",
        }

        for c in df.columns:
            cs = str(c).strip()
            for key, kw in keywords.items():
                if kw in cs and key not in cols:
                    cols[key] = c

        if "price_40" not in cols or "price_45" not in cols:
            for row_idx in range(min(3, len(df))):
                row = df.iloc[row_idx]
                for col_idx, val in enumerate(row):
                    s = str(val).strip() if pd.notna(val) else ""
                    for key, kw in keywords.items():
                        if kw in s and key not in cols:
                            cols[key] = df.columns[col_idx]

        return cols

    def _parse_amount(self, val):
        if pd.isna(val):
            return None
        s = str(val).strip().replace("$", "").replace(",", "")
        try:
            return int(float(s))
        except (ValueError, TypeError):
            return None

    def _read_combina_group(self, row, cols, key_region, key_loc):
        """从一行里读组的属性，返回 group dict 或 None（key_region 和 key_loc 必须存在）"""
        region_val = row[key_region] if key_region else None
        loc_val = row[key_loc] if key_loc else None
        return region_val, loc_val

    def process_nj_combina_sheet(self, df, file, quote):
        cols = self._find_combina_cols(df)

        result = {}
        group = []
        current_region = None
        current_prices = None
        current_no_cross_zone = "否"
        current_limit = None
        current_extra = None
        last_seen_prices = None
        niche_warehouse = set()

        key_price_40 = cols.get("price_40")
        key_price_45 = cols.get("price_45")
        key_no_cross = cols.get("no_cross")
        key_limit = cols.get("warehouse_limit")
        key_extra = cols.get("extra_per")
        key_remark = cols.get("remark")

        for index, row in df.iterrows():
            if key_remark and pd.notna(row.get(key_remark)):
                cell_value = str(row[key_remark])
                if "冷门仓点" in cell_value:
                    if pd.notna(row.iloc[1]):
                        niche_warehouse.add(row.iloc[1])

            region_changed = pd.notna(row.iloc[0]) and str(row.iloc[0]).strip() != ""

            if region_changed:
                if group and current_region:
                    if current_region not in result:
                        result[current_region] = []
                    result[current_region].append(
                        {
                            "prices": current_prices,
                            "location": self.extract_locations(group),
                            "no_cross_zone": current_no_cross_zone,
                            "warehouse_limit": current_limit,
                            "extra_per_warehouse": current_extra,
                        }
                    )
                    group = []
                current_region = str(row.iloc[0]).strip()
                p40 = row[key_price_40] if key_price_40 else None
                p45 = row[key_price_45] if key_price_45 else None
                if pd.notna(p40) and pd.notna(p45):
                    current_prices = [p40, p45]
                    last_seen_prices = current_prices
                elif pd.notna(p40):
                    current_prices = [p40, p40]
                    last_seen_prices = current_prices
                else:
                    current_prices = last_seen_prices

                if key_no_cross:
                    val = row.get(key_no_cross)
                    current_no_cross_zone = "是" if (pd.notna(val) and str(val).strip() == "是") else "否"
                else:
                    current_no_cross_zone = "否"

                current_limit = self._parse_amount(row.get(key_limit)) if (key_limit and current_no_cross_zone == "是") else None
                current_extra = self._parse_amount(row.get(key_extra)) if (key_extra and current_no_cross_zone == "是") else None

            if pd.notna(row.iloc[1]):
                group.append(row.iloc[1])
            elif all(pd.isna(row.iloc[i]) for i in range(0, 5)):
                if group and current_region:
                    if current_region not in result:
                        result[current_region] = []
                    result[current_region].append(
                        {
                            "prices": current_prices,
                            "location": self.extract_locations(group),
                            "no_cross_zone": current_no_cross_zone,
                            "warehouse_limit": current_limit,
                            "extra_per_warehouse": current_extra,
                        }
                    )
                    group = []
                    current_region = None

        if current_region and current_prices and group:
            if current_region not in result:
                result[current_region] = []
            result[current_region].append(
                {
                    "prices": current_prices,
                    "location": self.extract_locations(group),
                    "no_cross_zone": current_no_cross_zone,
                    "warehouse_limit": current_limit,
                    "extra_per_warehouse": current_extra,
                }
            )
        niche_warehouse = self.extract_locations(niche_warehouse)

        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "NJ_COMBINA",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_la_amazon_sheet(self, df, file, quote):
        result_amazon_dict = defaultdict(set)
        niche_warehouse = set()
        for index, row in df.iloc[1:].iterrows():
            if pd.notna(row.iloc[1]) and pd.notna(row.iloc[3]):
                if len(row) >= 6 and pd.notna(row.iloc[5]):
                    if "冷门仓点" in row.iloc[5]:
                        niche_warehouse.add(row.iloc[1])
                result_amazon_dict[row.iloc[3]].add(row.iloc[1])
        result = {
            key: self.extract_locations(list(values))
            for key, values in result_amazon_dict.items()
        }
        niche_warehouse = self.extract_locations(niche_warehouse)
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "LA_PUBLIC",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_la_combina_new_sheet(self, df, file, quote):
        cols = self._find_combina_cols(df)

        result = {}
        group = []
        region = None
        current_prices = None
        current_no_cross_zone = "否"
        last_seen_prices = None

        key_price_40 = cols.get("price_40")
        key_price_45 = cols.get("price_45")
        key_no_cross = cols.get("no_cross")

        for index, row in df.iloc[1:].iterrows():
            if not pd.notna(row.iloc[1]):
                continue
            region_changed = pd.notna(row.iloc[0]) and str(row.iloc[0]).strip() != ""
            if region_changed:
                if len(group) > 0:
                    if region not in result:
                        result[region] = []
                    new_group = [
                        item.split("-")[-1] if "Walmart" in item else item
                        for item in group
                    ]
                    result[region].append(
                        {
                            "prices": current_prices,
                            "location": new_group,
                            "no_cross_zone": current_no_cross_zone,
                        }
                    )
                    group = []
                region = str(row.iloc[0]).strip()
                p40 = row.get(key_price_40) if key_price_40 else None
                p45 = row.get(key_price_45) if key_price_45 else None
                if pd.notna(p40) and pd.notna(p45):
                    current_prices = [p40, p45]
                    last_seen_prices = current_prices
                else:
                    current_prices = last_seen_prices

                if key_no_cross:
                    val = row.get(key_no_cross)
                    current_no_cross_zone = "是" if (pd.notna(val) and str(val).strip() == "是") else "否"
                else:
                    current_no_cross_zone = "否"

            group_partial = str(row.iloc[1]).replace("\n", "/").split("/")
            group.extend(group_partial)

        if region and current_prices and group:
            if region not in result:
                result[region] = []
            result[region].append(
                {
                    "prices": current_prices,
                    "location": self.extract_locations(group),
                    "no_cross_zone": current_no_cross_zone,
                }
            )

        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "LA_COMBINA",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_la_combina_sheet(self, df, file, quote):
        cols = self._find_combina_cols(df)

        result = {}
        group = []
        niche_warehouse = set()
        region = None
        current_prices = None
        current_no_cross_zone = "否"
        last_seen_prices = None

        key_price_40 = cols.get("price_40")
        key_price_45 = cols.get("price_45")
        key_no_cross = cols.get("no_cross")
        key_remark = cols.get("remark")

        for index, row in df.iloc[1:].iterrows():
            if key_remark and pd.notna(row.get(key_remark)):
                cell_value = str(row[key_remark])
                if "冷门仓点" in cell_value:
                    warehouses = cell_value.split("冷门仓点：")[-1].split("、")
                    niche_warehouse.update([w.strip() for w in warehouses if w.strip()])

            p40 = row.get(key_price_40) if key_price_40 else None
            p45 = row.get(key_price_45) if key_price_45 else None
            new_price_group = pd.notna(p40) and pd.notna(p45)
            region_changed = pd.notna(row.iloc[0]) and str(row.iloc[0]).strip() != ""

            if region_changed or (region is None and new_price_group):
                if len(group) > 0:
                    if region not in result:
                        result[region] = []
                    result[region].append(
                        {
                            "prices": current_prices,
                            "location": self.extract_locations(group),
                            "no_cross_zone": current_no_cross_zone,
                        }
                    )
                    group = []

                region = row.iloc[0] if pd.notna(row.iloc[0]) else region

                if pd.notna(p40) and pd.notna(p45):
                    current_prices = [p40, p45]
                    last_seen_prices = current_prices
                elif pd.notna(p40):
                    current_prices = [p40, p40]
                    last_seen_prices = current_prices
                else:
                    current_prices = last_seen_prices

                if key_no_cross:
                    val = row.get(key_no_cross)
                    current_no_cross_zone = "是" if (pd.notna(val) and str(val).strip() == "是") else "否"
                else:
                    current_no_cross_zone = "否"

            group.extend(row.iloc[i] for i in range(2, 5) if pd.notna(row.iloc[i]))
            if pd.notna(row.iloc[1]):
                group.append(row.iloc[1])

        if region and current_prices and group:
            if region not in result:
                result[region] = []
            result[region].append(
                {
                    "prices": current_prices,
                    "location": self.extract_locations(group),
                    "no_cross_zone": current_no_cross_zone,
                }
            )
        niche_warehouse = self.extract_locations(niche_warehouse)

        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "LA_COMBINA",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_sav_amazon_sheet(self, df, file, quote):
        result_amazon_dict = defaultdict(set)
        result_walmart_dict = defaultdict(set)
        niche_warehouse = set()
        flag_walmart = 0
        for index, row in df.iloc[1:].iterrows():
            cell_value = str(row.iloc[3])
            if pd.notna(row.iloc[3]) and "冷门仓点" in cell_value:
                niche_warehouse.add(row.iloc[0])
            if not flag_walmart and "walmart" in str(row.iloc[0]).strip().lower():
                flag_walmart = True  # 如果某一行第一列写了walmart，就切换result_walmart_dict处理后续工作
                continue
            if pd.notna(row.iloc[0]) and pd.notna(
                row.iloc[2]
            ):  # 第一列是仓点，第三列是价格
                if flag_walmart:
                    result_walmart_dict[row.iloc[2]].add(row.iloc[0])
                else:
                    result_amazon_dict[row.iloc[2]].add(row.iloc[0])
        result = {
            "SAV_WALMART": {
                k: self.extract_locations(list(v))
                for k, v in result_walmart_dict.items()
            },
            "SAV_AMAZON": {
                k: self.extract_locations(list(v))
                for k, v in result_amazon_dict.items()
            },
        }
        niche_warehouse = self.extract_locations(niche_warehouse)
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "SAV_PUBLIC",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_sav_combina_sheet(self, df, file, quote):
        cols = self._find_combina_cols(df)

        result = {}
        group = []
        current_region = None
        current_prices = None
        current_no_cross_zone = "否"
        last_seen_prices = None
        niche_warehouse = set()

        key_price_40 = cols.get("price_40")
        key_price_45 = cols.get("price_45")
        key_no_cross = cols.get("no_cross")
        key_remark = cols.get("remark")

        for index, row in df.iterrows():
            if key_remark and pd.notna(row.get(key_remark)):
                cell_value = str(row[key_remark])
                if "冷门仓点" in cell_value:
                    if pd.notna(row.iloc[1]):
                        niche_warehouse.add(row.iloc[1])

            region_changed = pd.notna(row.iloc[0]) and str(row.iloc[0]).strip() != ""

            if region_changed:
                if group and current_region:
                    if current_region not in result:
                        result[current_region] = []
                    result[current_region].append(
                        {
                            "prices": current_prices,
                            "location": self.extract_locations(group),
                            "no_cross_zone": current_no_cross_zone,
                        }
                    )
                    group = []
                current_region = str(row.iloc[0]).strip()
                p40 = row.get(key_price_40) if key_price_40 else None
                p45 = row.get(key_price_45) if key_price_45 else None
                if pd.notna(p40) and pd.notna(p45):
                    current_prices = [p40, p45]
                    last_seen_prices = current_prices
                elif pd.notna(p40):
                    current_prices = [p40, p40]
                    last_seen_prices = current_prices
                else:
                    current_prices = last_seen_prices

                if key_no_cross:
                    val = row.get(key_no_cross)
                    current_no_cross_zone = "是" if (pd.notna(val) and str(val).strip() == "是") else "否"
                else:
                    current_no_cross_zone = "否"

            if pd.notna(row.iloc[1]):
                group.append(row.iloc[1])
            elif all(pd.isna(row.iloc[i]) for i in range(0, 5)):
                if group and current_region:
                    if current_region not in result:
                        result[current_region] = []
                    result[current_region].append(
                        {
                            "prices": current_prices,
                            "location": self.extract_locations(group),
                            "no_cross_zone": current_no_cross_zone,
                        }
                    )
                    group = []
                    current_region = None

        if current_region and current_prices and group:
            if current_region not in result:
                result[current_region] = []
            result[current_region].append(
                {
                    "prices": current_prices,
                    "location": self.extract_locations(group),
                    "no_cross_zone": current_no_cross_zone,
                }
            )
        niche_warehouse = self.extract_locations(niche_warehouse)

        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "SAV_COMBINA",
            "details": result,
            "niche_warehouse": niche_warehouse,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def get_direct_frame_fee(self, frame_fee_col_idx, row):
        direct_frame_fee = 0  # 默认值为0
        # 第一步：校验索引是否为有效整数
        if isinstance(frame_fee_col_idx, int) and 0 <= frame_fee_col_idx < len(row):
            try:
                # 第二步：取值并处理空值
                fee_value = row.iloc[frame_fee_col_idx]
                # 排除pandas的NaN/NaT空值
                if not pd.isna(fee_value):
                    # 第三步：转字符串去空格，尝试转数字
                    fee_str = str(fee_value).strip()
                    if fee_str:  # 非空字符串才转换
                        direct_frame_fee = float(fee_str)
            except (ValueError, TypeError):
                # 无法转数字（如"备注"），保留0
                direct_frame_fee = 0
            except Exception:
                # 其他意外报错，兜底保留0
                direct_frame_fee = 0
        return direct_frame_fee

    def process_payable_direct_sheet(self, df, file, quote):
        header_row_idx = None
        for idx, row in df.iterrows():
            if "目的港" in str(row.iloc[0]):
                header_row_idx = idx
                break

        if header_row_idx is None:
            raise ValueError("未找到包含'目的港'的标题行")
        # 找到供应商价格部分的最大列值，因为供应商和后面ZEM的有重复列名，是以找到的第一个单元格为价格的前一个单元格的列值为准
        max_col = len(df.columns)
        max_col = 0
        for idx, row in df.iterrows():
            for col_idx, cell in enumerate(row.iloc[0:]):
                if isinstance(cell, str) and "柜子拒收再送回仓库费" in cell:
                    max_col = col_idx - 1
        # 获取各列的位置映射
        col_mapping = {
            "warehouse": None,  # 目的港
            "warehouse_precise": None,  # 仓点
            "carrier": None,  # 供应商
            "price": None,  # 报价
            "chassis": None,  # 等候费
            "direct_frame_fee": None,  # 直送车架费/每天
        }
        for col_idx, cell in enumerate(df.iloc[header_row_idx]):
            if col_idx > max_col:
                break
            cell_value = str(cell).strip()
            if cell_value == "目的港":
                col_mapping["warehouse"] = col_idx
            elif cell_value == "仓点":
                col_mapping["warehouse_precise"] = col_idx
            elif cell_value == "供应商":
                col_mapping["carrier"] = col_idx
            elif cell_value == "报价":
                col_mapping["price"] = col_idx
            elif cell_value == "托架费/等候费/存储费":
                col_mapping["chassis"] = col_idx
            elif cell_value == "车架费/每天":
                col_mapping["direct_frame_fee"] = col_idx

        result = defaultdict(lambda: defaultdict(dict))

        # 处理数据行
        for idx, row in df.iterrows():
            # 跳过标题行和空行
            if idx <= header_row_idx or pd.isna(row.iloc[col_mapping["warehouse"]]):
                continue

            warehouse = str(row.iloc[col_mapping["warehouse"]]).strip()
            warehouse_precise = str(row.iloc[col_mapping["warehouse_precise"]]).strip()
            carrier = str(row.iloc[col_mapping["carrier"]]).strip()
            price = str(row.iloc[col_mapping["price"]]).strip()
            chassis = str(row.iloc[col_mapping["chassis"]]).strip()
            frame_fee_col_idx = col_mapping.get("direct_frame_fee")
            direct_frame_fee = self.get_direct_frame_fee(frame_fee_col_idx, row)

            if "NJ" in warehouse or "NY" in warehouse:
                warehouse = "NJ"
            warehouse_precise = warehouse_precise.replace(" ", "")
            if "/" in warehouse_precise:
                warehouse_list = []
                parts = warehouse_precise.split("/")
                prefix = "".join(
                    [char for char in parts[0] if not char.isdigit()]
                )  # 提取前缀（去掉数字）
                nums = []
                for part in parts:
                    if part.isdigit():  # 如果是纯数字
                        nums.append(part)
                    else:  # 如果不是纯数字（如 ONT8），提取末尾的数字
                        nums.append("".join([char for char in part if char.isdigit()]))
                # 组合前缀和数字
                warehouse_list.extend([f"{prefix}{num}" for num in nums])
                for wh in warehouse_list:
                    result[warehouse][wh][carrier] = {
                        "price": float(price),
                        "chassis": chassis,
                        "direct_frame_fee": float(direct_frame_fee)
                    }
            else:
                result[warehouse][warehouse_precise][carrier] = {
                    "price": float(price),
                    "chassis": chassis,
                    "direct_frame_fee": float(direct_frame_fee)
                }
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "PAYABLE_DIRECT",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_payable_sheet(self, df, file, quote):
        header_row_idx = None
        for idx, row in df.iterrows():
            if "目的港" in str(row.iloc[0]):
                header_row_idx = idx
                break

        if header_row_idx is None:
            raise ValueError("未找到包含'目的港'的标题行")

        # 找到供应商价格部分的最大列值，因为供应商和后面ZEM的有重复列名，是以找到的第二个单元格为提柜费时的前一个单元格的列值为准
        max_col = len(df.columns)
        flag = False
        max_col = 0
        for idx, row in df.iterrows():
            for col_idx, cell in enumerate(row.iloc[0:]):
                if isinstance(cell, str) and not flag and "提柜费" in cell:
                    flag = True
                elif isinstance(cell, str) and flag and "提柜费" in cell:
                    max_col = col_idx - 1
            if flag:
                break

        # 获取各列的位置映射
        col_mapping = {
            "warehouse": None,  # 目的港
            "warehouse_precise": None,  # 仓库
            "carrier": None,  # 供应商
            "basic_40": None,  # 40尺
            "basic_45": None,  # 45尺
            "chassis": None,  # 车架费
            "overweight": None,  # 提柜超重费
            "arrive_warehouse": None,  # 入库
            "palletization": None,  # 拆柜
        }
        # 根据标题名确定标题的列
        for col_idx, cell in enumerate(df.iloc[header_row_idx]):
            if col_idx > max_col:
                break
            cell_value = str(cell).strip()
            if cell_value == "目的港":
                col_mapping["warehouse"] = col_idx
            elif cell_value == "仓库":
                col_mapping["warehouse_precise"] = col_idx
            elif cell_value == "供应商":
                col_mapping["carrier"] = col_idx
            elif cell_value == "40尺":
                col_mapping["basic_40"] = col_idx
            elif cell_value == "45尺":
                col_mapping["basic_45"] = col_idx
            elif cell_value == "车架费价格":
                col_mapping["chassis"] = col_idx
            elif cell_value == "车架费免费天数":
                col_mapping["chassis_free_day"] = col_idx
            elif "提柜超重费" in cell_value:
                col_mapping["overweight"] = col_idx

        # 处理入库和拆柜列
        prev_row = df.iloc[header_row_idx - 1] if header_row_idx > 0 else None
        if prev_row is not None:
            for col_idx, cell in enumerate(prev_row):
                if col_idx > max_col:
                    break
                cell_value = str(cell).strip()
                if "入库" in cell_value:
                    col_mapping["arrive_warehouse"] = col_idx
                elif "拆柜" in cell_value:
                    col_mapping["palletization"] = col_idx
        # 初始化结果数据结构（使用defaultdict自动创建嵌套结构）
        result = defaultdict(lambda: defaultdict(dict))

        # 处理数据行
        for idx, row in df.iterrows():
            # 跳过标题行和空行
            if idx <= header_row_idx or pd.isna(row.iloc[col_mapping["warehouse"]]):
                continue

            warehouse = str(row.iloc[col_mapping["warehouse"]]).strip()
            warehouse_precise = str(row.iloc[col_mapping["warehouse_precise"]]).strip()
            carrier = str(row.iloc[col_mapping["carrier"]]).strip()

            # 处理合并单元格情况（入库和拆柜）
            arrive_warehouse = None
            palletization = None
            if col_mapping["arrive_warehouse"] is not None:
                if col_mapping["palletization"] is None:  # 合并单元格情况
                    arrive_warehouse = row.iloc[col_mapping["arrive_warehouse"]]
                else:
                    arrive_warehouse = row.iloc[col_mapping["arrive_warehouse"]]
                    palletization = row.iloc[col_mapping["palletization"]]

            # 构建记录
            record = {
                "basic_40": (
                    row.iloc[col_mapping["basic_40"]]
                    if col_mapping["basic_40"] is not None
                    else None
                ),
                "basic_45": (
                    row.iloc[col_mapping["basic_45"]]
                    if col_mapping["basic_45"] is not None
                    else None
                ),
                "chassis": (
                    row.iloc[col_mapping["chassis"]]
                    if col_mapping["chassis"] is not None
                    else None
                ),
                "chassis_free_day": (
                    row.iloc[col_mapping["chassis_free_day"]]
                    if col_mapping["chassis_free_day"] is not None
                    else None
                ),
                "overweight": (
                    row.iloc[col_mapping["overweight"]]
                    if col_mapping["overweight"] is not None
                    else None
                ),
                "arrive_warehouse": arrive_warehouse,
                "palletization": palletization,
            }

            # 清理空值
            record = {k: v for k, v in record.items() if pd.notna(v)}

            # 添加到结果
            result[warehouse][warehouse_precise][carrier] = record
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "PAYABLE",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_combine_stipulate(self, df, file, quote):
        result = {
            "global_rules": {},
            "warehouse_pricing": {},
            "special_warehouse": {},
            "tiered_pricing": {},
        }
        current_section = None
        for index, row in df.iterrows():
            if pd.notna(row.iloc[0]) and "▶" in str(row.iloc[0]):
                current_section = str(row.iloc[0]).strip("▶ ").strip()
                continue
            if (
                str(row.iloc[0]) == "参数名称"  # 检查是否标题行
                or str(row.iloc[0]) == "仓库"  # 检查是否包含warehouse(不区分大小写)
                or str(row.iloc[0]) == "warehouse"
                or not pd.notna(row.iloc[0])  # 检查是否空值
            ):
                continue
            if current_section == "global_rules":
                rule_name = str(row.iloc[0]).strip()
                rule_value = row.iloc[1]
                exception_zone = row.iloc[2] if pd.notna(row.iloc[2]) else None
                exception_value = row.iloc[3] if pd.notna(row.iloc[3]) else None

                result["global_rules"][rule_name] = {
                    "default": rule_value,
                    "exceptions": (
                        {exception_zone: exception_value} if exception_zone else {}
                    ),
                }
            elif current_section == "warehouse_pricing":
                warehouse = str(row.iloc[0])
                result["warehouse_pricing"][warehouse] = {
                    "base_40ft": row.iloc[1],
                    "base_45ft": row.iloc[2],
                    "nonmix_40ft": row.iloc[3],
                    "nonmix_45ft": row.iloc[4],
                    "pickup_min": row.iloc[5],
                    "pickup_max": row.iloc[6],
                    "palletizing": row.iloc[7] if pd.notna(row.iloc[7]) else None,
                    "nonmix_53ft": row.iloc[8] if pd.notna(row.iloc[8]) else None,
                }
            elif current_section == "special_warehouse":
                warehouse = str(row.iloc[0])
                destination = str(row.iloc[1])
                multiplier = str(row.iloc[2])
                if warehouse in result["special_warehouse"]:
                    if (
                        result["special_warehouse"][warehouse]["multiplier"]
                        == multiplier
                    ):
                        # 确保destination是列表形式
                        if not isinstance(
                            result["special_warehouse"][warehouse]["destination"], list
                        ):
                            result["special_warehouse"][warehouse]["destination"] = [
                                result["special_warehouse"][warehouse]["destination"]
                            ]
                        result["special_warehouse"][warehouse]["destination"].append(
                            destination
                        )
                        continue
                result["special_warehouse"][warehouse] = {
                    "destination": [destination],  # 始终存储为列表
                    "multiplier": multiplier,
                }
            elif current_section == "tiered_pricing":  # LA附加的超出仓点数量加收费用
                warehouse = str(row.iloc[0])
                min_points = str(row.iloc[1])
                max_points = str(row.iloc[2])
                fee = int(row.iloc[3])
                note = str(row.iloc[4].strip())
                addition_rule = {
                    "min_points": min_points,
                    "max_points": max_points,
                    "fee": fee,
                    "note": note,
                }
                if warehouse not in result["tiered_pricing"]:
                    result["tiered_pricing"][warehouse] = []
                result["tiered_pricing"][warehouse].append(addition_rule)
        # 板数小数规则为可选项；旧报价表没有这些参数时保持原计算方式。
        for prefix in ("hot", "cold"):
            keys = [f"{prefix}_pallet_{suffix}" for suffix in ("threshold", "below", "above")]
            supplied = [key for key in keys if key in result["global_rules"]]
            if not supplied:
                continue
            if len(supplied) != len(keys):
                raise ValueError(f"组合柜规则中 {prefix} 板数规则必须同时填写：{', '.join(keys)}")
            for key in keys:
                rule = result["global_rules"][key]
                values = {"default": rule["default"], **rule["exceptions"]}
                for zone, raw in values.items():
                    try:
                        value = float(raw)
                    except (ValueError, TypeError) as exc:
                        raise ValueError(f"板数规则 {key}（{zone}）必须为数字") from exc
                    if not math.isfinite(value) or not 0 <= value <= 1 or (key.endswith("threshold") and value == 1):
                        raise ValueError(f"板数规则 {key}（{zone}）超出范围：分界值须为0至小于1，补板数须为0至1")
                    if zone == "default":
                        rule["default"] = value
                    else:
                        rule["exceptions"][zone] = value
        # 整柜件数限制为可选项，阈值和固定加收金额必须成对配置。
        pcs_keys = ("pcs_limit", "overpcs_fee")
        if any(key in result["global_rules"] for key in pcs_keys):
            if not all(key in result["global_rules"] for key in pcs_keys):
                raise ValueError("组合柜件数规则必须同时填写 pcs_limit 和 overpcs_fee")
            for key in pcs_keys:
                rule = result["global_rules"][key]
                for zone, raw in {"default": rule["default"], **rule["exceptions"]}.items():
                    try:
                        value = float(raw)
                    except (ValueError, TypeError, OverflowError) as exc:
                        raise ValueError(f"组合柜规则 {key}（{zone}）必须为非负数字") from exc
                    if not math.isfinite(value) or value < 0 or (key == "pcs_limit" and not value.is_integer()):
                        raise ValueError(f"组合柜规则 {key}（{zone}）无效：件数上限须为非负整数，超件费须为非负金额")
                    value = int(value) if key == "pcs_limit" else round(value, 2)
                    if zone == "default":
                        rule["default"] = value
                    else:
                        rule["exceptions"][zone] = value
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "COMBINA_STIPULATE",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def process_direct_sheet(self, df, file, quote):
        # 从A列，先看下哪些单元格满足：是合并单元格且包含‘提拆’两个字，这种都是仓库的提拆费，因为不确定未来会增减仓库，所以这个是动态的
        file.seek(0)
        file_content = file.read()
        wb = load_workbook(filename=BytesIO(file_content))
        ws = wb["整柜直送"]
        merge_range = []
        merged_cells = ws.merged_cells.ranges
        for merged_cell in merged_cells:
            if (
                merged_cell.min_col == 1 and merged_cell.max_col == 1
            ):  # 只处理 A 列的合并单元格
                cell_value = ws.cell(row=merged_cell.min_row, column=1).value
                if cell_value:
                    # 记录合并单元格的范围
                    merge_range.append(
                        (
                            f"A{merged_cell.min_row}-A{merged_cell.max_row}",
                            merged_cell.min_row,
                            merged_cell.max_row,
                        )
                    )
        # 之后，就开始将‘整柜直送’sheet表存到数据库，其中仓库的提拆打托费的存储方式是'warehouse':{'20':x,'40':x,'45':x}，剩下的都是字段和费用一一对应的
        result = {"pickup": {}}
        max_row = 0  # 这个是记一下表示仓库的提拆费用的最后一行是多少
        for cell_range, start_row, end_row in merge_range:
            location = []
            max_row = max(max_row, end_row)
            fee_dict = {}
            location = []
            for row in range(start_row - 2, end_row - 1):
                if pd.notna(df.iloc[row, 3]):  # 如果价格列不是空，说明是一个新的价格组
                    if location:
                        if price in fee_dict:
                            fee_dict[price].extend(location)
                        else:
                            fee_dict[price] = location  # 先把上一组记录上
                    price = df.iloc[row, 3]
                    location = [
                        re.sub(
                            r"^([A-Za-z]{3})\s(\d)$",
                            r"\1\2",  # Remove space between 3 letters and 1 digit
                            f"{prefix}{part}" if part.isdigit() else part,
                        )
                        for i in range(1, 3)
                        if pd.notna(df.iloc[row, i])
                        and not re.search("[\u4e00-\u9fff]", str(df.iloc[row, i]))
                        for part in str(df.iloc[row, i]).split("/")
                        for prefix in [
                            "".join(
                                [
                                    char
                                    for char in str(df.iloc[row, i]).split("/")[0]
                                    if not char.isdigit()
                                ]
                            )
                        ]
                    ]
                else:  # 说明价格键已经有了，这里只加上仓点就行
                    location.extend(
                        re.sub(
                            r"^([A-Za-z]{3})\s(\d)$",
                            r"\1\2",  # Remove space between 3 letters and 1 digit
                            f"{prefix}{part}" if part.isdigit() else part,
                        )
                        for i in range(1, 3)
                        if pd.notna(df.iloc[row, i])
                        and not re.search("[\u4e00-\u9fff]", str(df.iloc[row, i]))
                        for part in str(df.iloc[row, i]).split("/")
                        for prefix in [
                            "".join(
                                [
                                    char
                                    for char in str(df.iloc[row, i]).split("/")[0]
                                    if not char.isdigit()
                                ]
                            )
                        ]
                    )
            if price in fee_dict:
                fee_dict[price].extend(location)
            else:
                fee_dict[price] = location
            for price, locations in fee_dict.items():
                cleaned_locations = [
                    re.sub(r"^([A-Za-z]{3})\s(\d)$", r"\1\2", loc) for loc in locations
                ]
                if price in result["pickup"]:
                    result["pickup"][price].extend(cleaned_locations)
                else:
                    result["pickup"][price] = cleaned_locations
        remaining_data = df.iloc[max_row + 1 :]
        result["二次派送"] = {}
        for row in remaining_data.itertuples(index=False):
            if pd.notna(row[1]) and "报价" not in str(row[1]):
                if "二次派送" in row[0]:  # 因为有两条二次派送记录，涉及的仓点不一样
                    pattern = r"[A-Z]{3}\d(?:/\d)?"
                    locations = re.findall(pattern, row[0])
                    locations = self.extract_locations(locations)
                    result["二次派送"][row[1]] = locations
                else:
                    if "实报实销" in str(row[1]):
                        cell_1 = "实报实销"
                    else:
                        cell_1 = row[1]
                    cell = re.sub(
                        r"[【】（）(){}[\]]+.*?[【】（）(){}[\]]+", "", row[0]
                    ).strip()
                    if "/" in cell:
                        variable = re.findall(r"[\u4e00-\u9fff]+", cell)[0]
                        result[variable] = cell_1
                    else:  # 没有/的表示只有一个名字，可能没有中文名
                        temp = cell.lstrip("0123456789、")
                        result[temp] = cell_1
        # 创建 FeeDetail 记录
        fee_detail_data = {
            "quotation_id": quote,
            "fee_detail_id": str(uuid.uuid4())[:4].upper(),
            "fee_type": "direct",
            "details": result,
        }
        fee_detail = FeeDetail(**fee_detail_data)
        fee_detail.save()

    def clean_destination(self, destination: str) -> str:
        """清理目的地字符串"""
        if pd.isna(destination) or destination is None:
            return ""
        
        destination = str(destination).strip()
        
        # 第一步：移除中文内容和特殊字符
        destination = re.sub(r'[\u4e00-\u9fff]+', '', destination)
        destination = re.sub(r'[【】（）(){}[\]"\'"“”]', '', destination)
        destination = re.sub(r'\s+', ' ', destination).strip()
        
        # 第二步：应用原有的 extract_locations 逻辑
        destination = destination.split("（")[0].split("(")[0].strip()
        
        # 处理沃尔玛格式
        parts = destination.split("-")
        destination = parts[1] if len(parts) > 1 else parts[0]
        destination = destination.strip()
        
        # 移除"新增"字样
        destination = destination.replace("新增", "").strip()
        
        # 第三步：处理斜杠分隔的情况
        if "/" in destination:
            parts = destination.split("/")
            prefix = "".join([char for char in parts[0] if not char.isdigit()])
            nums = []
            for part in parts:
                if part.isdigit():
                    nums.append(part)
                else:
                    # 提取非纯数字部分中的数字
                    num_part = "".join([char for char in part if char.isdigit()])
                    if num_part:
                        nums.append(num_part)
            # 组合前缀和数字
            if nums:
                destination = f"{prefix}{nums[0]}"  # 返回第一个组合结果
            else:
                destination = prefix
        
        # 第四步：最终格式规范化
        # 处理 LA 1 -> LA1 这样的格式
        destination = re.sub(r'^([A-Z]{2,3})\s+(\d+)$', r'\1\2', destination)
        
        return destination
    
    def extract_locations(self, locations: Union[List[str], str]) -> List[str]:
        if isinstance(locations, str):
            locations = [locations]
        
        result = []
        for loc in locations:
            if pd.isna(loc) or loc is None:
                continue
                
            cleaned_loc = self.clean_destination(str(loc))
            
            # 特殊处理：私人地址保留原样
            if "私人地址" in str(loc):
                result.append(str(loc).strip())
            elif cleaned_loc and cleaned_loc not in result:
                result.append(cleaned_loc)
        
        return result

    def validate_sheet_structure(self, df: pd.DataFrame, expected_columns: Dict[str, List[str]]) -> Tuple[bool, List[str]]:
        """验证sheet表结构"""
        errors = []
        actual_columns = [str(col).strip().lower() for col in df.columns]
        
        for col_name, expected_versions in expected_columns.items():
            found = False
            for expected in expected_versions:
                if any(expected.lower() in actual_col for actual_col in actual_columns):
                    found = True
                    break
            if not found:
                errors.append(f"缺少必要列: {col_name} (可能的形式: {', '.join(expected_versions)})")
        
        return len(errors) == 0, errors
    
    def format_validation_errors(self, sheet_name: str, errors: List[str]) -> str:
        """格式化验证错误信息"""
        if not errors:
            return f"✅ {sheet_name} - 格式正确"
        
        error_msg = f"❌ {sheet_name} - 格式错误:\n"
        for error in errors:
            error_msg += f"   • {error}\n"
        return error_msg
    
    def debug_location_processing(self, original_locations: List[str]) -> Dict[str, Any]:
        """
        调试位置处理过程，用于前端展示处理详情
        """
        debug_info = {}
        
        for loc in original_locations:
            if pd.isna(loc) or loc is None:
                continue
                
            original = str(loc)
            steps = []
            current = original
            
            # 步骤1: 基础清理
            current = current.strip()
            steps.append(f"初始: {current}")
            
            # 步骤2: 移除中文和特殊字符
            current = re.sub(r'[\u4e00-\u9fff]+', '', current)
            current = re.sub(r'[【】（）(){}[\]"\'"“”]', '', current)
            steps.append(f"移除中文特殊字符: {current}")
            
            # 步骤3: 移除括号内容
            current = current.split("（")[0].split("(")[0].strip()
            steps.append(f"移除括号: {current}")
            
            # 步骤4: 处理沃尔玛格式
            parts = current.split("-")
            current = parts[1] if len(parts) > 1 else parts[0]
            current = current.strip()
            steps.append(f"处理沃尔玛格式: {current}")
            
            # 步骤5: 移除"新增"
            current = current.replace("新增", "").strip()
            steps.append(f"移除新增: {current}")
            
            # 步骤6: 处理斜杠
            if "/" in current:
                parts = current.split("/")
                prefix = "".join([char for char in parts[0] if not char.isdigit()])
                nums = []
                for part in parts:
                    if part.isdigit():
                        nums.append(part)
                    else:
                        num_part = "".join([char for char in part if char.isdigit()])
                        if num_part:
                            nums.append(num_part)
                if nums:
                    current = f"{prefix}{nums[0]}"
                else:
                    current = prefix
                steps.append(f"处理斜杠: {current}")
            
            # 步骤7: 最终格式化
            current = re.sub(r'^([A-Z]{2,3})\s+(\d+)$', r'\1\2', current)
            steps.append(f"最终结果: {current}")
            
            debug_info[original] = {
                'final': current,
                'steps': steps,
                'changed': original != current
            }
        
        return debug_info
    
    def enhanced_extract_locations(self, locations: Union[List[str], str]) -> Dict[str, List[str]]:
        """
        增强版位置提取，返回更详细的结果
        """
        if isinstance(locations, str):
            locations = [locations]
        
        original_locations = [str(loc) for loc in locations if pd.notna(loc) and loc is not None]
        cleaned_locations =self.extract_locations(locations)
        
        return {
            'original': original_locations,
            'cleaned': cleaned_locations,
            'changes': [
                f"{orig} -> {cleaned}" 
                for orig, cleaned in zip(original_locations, cleaned_locations) 
                if orig != cleaned
            ]
        }
    def handle_upload_payable_quote_post(self, request: HttpRequest) -> dict[str, Any]:
        order_form = OrderForm(request.POST)
        effective_date = request.POST.get("effective_date")
        form = UploadFileForm(request.POST, request.FILES)
        if form.is_valid():
            uploaded_file = form.cleaned_data["file"]
            base_name, extension = os.path.splitext(uploaded_file.name)
            updated_count = QuotationMaster.objects.filter(quote_type="payable").count()
            count = updated_count + 1
            # 创建 FeeDetail 记录
            upload_date = datetime.now()
            quotation_id = upload_date.strftime("%m%d") + str(uuid.uuid4())[:4].upper()
            quotation_id = quotation_id.replace(" ", "").upper()
            quote_data = {
                "quotation_id": quotation_id,
                "upload_date": upload_date,
                "version": count,
                "filename": base_name,
                "is_user_exclusive": False,
                "exclusive_user": None,
                "effective_date": effective_date,
                "quote_type": "payable",
            }
            quote = QuotationMaster(**quote_data)
            quote.save()
            # 读表内容
            file = request.FILES["file"]
            excel_file = pd.ExcelFile(file)
            SHEET_HANDLERS = {
                "提拆": self.process_payable_sheet,  # 已验证
                "直送": self.process_payable_direct_sheet,
            }
            for sheet_name in excel_file.sheet_names:
                df = excel_file.parse(sheet_name)
                if sheet_name in SHEET_HANDLERS:
                    handler = SHEET_HANDLERS[sheet_name]
                    handler(df, file, quote)
        quotes = QuotationMaster.objects.filter(quote_type="payable")
        context = {"quotes": quotes}
        return self.template_payable_quote_master, context

    def _update_quote_hot_warehouses(self, quote):
        """仅整理本次上传的报价明细，与历史数据整理按钮使用同一提取规则。"""
        fees = list(FeeDetail.objects.filter(quotation_id=quote))
        for fee in fees:
            try:
                fee.hot_warehouse = fee.get_hot_warehouse_locations()
            except (ValueError, TypeError, SyntaxError) as exc:
                raise ValueError(f"报价明细 {fee.fee_type} 热门仓点归纳失败：{exc}") from exc
        if fees:
            FeeDetail.objects.bulk_update(fees, ["hot_warehouse"], batch_size=200)

    def handle_upload_quote_post(self, request: HttpRequest) -> dict[str, Any]:
        order_form = OrderForm(request.POST)
        if order_form.is_valid():
            customer = order_form.cleaned_data.get("customer_name")
        is_user_exclusive = request.POST.get("is_user_exclusive")
        effective_date = request.POST.get("effective_date")
        form = UploadFileForm(request.POST, request.FILES)
        if form.is_valid():
            uploaded_file = form.cleaned_data["file"]
            base_name, extension = os.path.splitext(uploaded_file.name)
            updated_count = QuotationMaster.objects.filter(
                quote_type="receivable"
            ).count()
            count = updated_count + 1
            # 创建 FeeDetail 记录
            upload_date = datetime.now()
            quotation_id = upload_date.strftime("%m%d") + str(uuid.uuid4())[:4].upper()
            quotation_id = quotation_id.replace(" ", "").upper()
            quote_data = {
                "quotation_id": quotation_id,
                "upload_date": upload_date,
                "version": count,
                "filename": base_name,
                "is_user_exclusive": (
                    (is_user_exclusive.lower() == "on") if is_user_exclusive else False
                ),
                "exclusive_user": customer,
                "effective_date": effective_date,
                "quote_type": "receivable",
            }
            quote = QuotationMaster(**quote_data)
            quote.save()

            file = request.FILES["file"]
            excel_file = pd.ExcelFile(file)

            if "一件代发" in excel_file.sheet_names:
                df = excel_file.parse("一件代发")
                quote.is_dropship = True
                quote.save()
                self.process_dropship_sheet(df, quote)
                self._update_quote_hot_warehouses(quote)
                quotes = QuotationMaster.objects.filter(quote_type="receivable").order_by("-id")
                context = {"quotes": quotes}
                return self.template_quote_master, context

            # 因为7/15之后的组合柜报价格式变了，所以需要判断一下
            la_combina_handler = self.process_la_combina_sheet
            effective_date_obj = datetime.strptime(effective_date, "%Y-%m-%d").date()
            cutoff_date = datetime.strptime("2025-07-15", "%Y-%m-%d").date()
            if effective_date_obj >= cutoff_date:
                la_combina_handler = self.process_la_combina_new_sheet

            def normalize_sheet_name(name: str) -> str:
                if not name:
                    return ""
                cleaned = str(name).strip()
                aliases = {
                    "SAV亚马逊派送费": "SAV亚马逊派送表",
                }
                return aliases.get(cleaned, cleaned)

            SHEET_HANDLERS = {
                "码头费用说明": self.process_preport_sheet,  # 已验证
                "仓库库内操作费": self.process_warehouse_sheet,  # 已验证
                "NJ本地派送": self.process_nj_local_sheet,  # 没有冷门仓点
                "NJ亚马逊派送费": self.process_nj_amazon_sheet,  # 已验证，有仓点分类，记录冷门仓点
                "NJ组合柜": self.process_nj_combina_sheet,  # 已验证，有仓点分类，记录冷门仓点
                "LA亚马逊派送费": self.process_la_amazon_sheet,  # 已验证，有仓点分类，记录冷门仓点
                "LA组合柜": la_combina_handler,  # 已验证，有仓点分类，记录冷门仓点
                "SAV亚马逊派送表": self.process_sav_amazon_sheet,  # 已验证，有仓点分类，记录冷门仓点
                "SAV组合柜": self.process_sav_combina_sheet,  # 已验证，有仓点分类，记录冷门仓点
                "整柜直送": self.process_direct_sheet,  # 已验证
                "组合柜规则": self.process_combine_stipulate,
                # "LA本地派送": self.process_la_local_sheet,
            }
            # 可选工作表缺失不拦截上传；存在时仍按 SHEET_HANDLERS 正常解析。
            optional_sheets = {"LA亚马逊派送费", "LA组合柜", "NJ组合柜", "SAV组合柜"}
            excel_sheets = {normalize_sheet_name(n) for n in excel_file.sheet_names}
            required_sheets = set(SHEET_HANDLERS.keys()) - optional_sheets
            missing_sheets = required_sheets - excel_sheets

            if missing_sheets:
                missing_sheet_list = ", ".join(sorted(missing_sheets))
                raise ValueError(f"警告：Excel文件缺少以下工作表: {missing_sheet_list}")
            processed_sheet_keys = set()
            for sheet_name in excel_file.sheet_names:
                sheet_key = normalize_sheet_name(sheet_name)
                if sheet_key in processed_sheet_keys:
                    continue
                processed_sheet_keys.add(sheet_key)
                if sheet_key in SHEET_HANDLERS:
                    df = excel_file.parse(sheet_name)
                    handler = SHEET_HANDLERS[sheet_key]
                    handler(df, file, quote)
            self._update_quote_hot_warehouses(quote)
        quotes = QuotationMaster.objects.filter(quote_type="receivable").order_by("-id")
        context = {"quotes": quotes}
        return self.template_quote_master, context

    def handle_new_quote_get(self, request: HttpRequest) -> dict[str, Any]:
        quote_form = QuoteForm()
        quote_formset = formset_factory(QuoteForm, extra=1)
        context = {
            "quote_form": quote_form,
            "quote_formset": quote_formset,
            "step": "create",
        }
        return context

    def handle_history_quote_get(self, request: HttpRequest) -> dict[str, Any]:
        current_date = datetime.now().date()
        start_date = current_date + timedelta(days=-30)
        end_date = current_date
        context = {
            "start_date": start_date.strftime("%Y-%m-%d"),
            "end_date": end_date.strftime("%Y-%m-%d"),
        }
        return context

    def handle_edit_get(self, request: HttpRequest) -> dict[str, Any]:
        quote_id = request.GET.get("qid")
        quote = Quote.objects.select_related("warehouse", "customer_name").get(
            quote_id=quote_id
        )
        quote_form = QuoteForm(instance=quote)
        context = {
            "quote": quote,
            "quote_form": quote_form,
        }
        return context

    def handle_create_post(self, request: HttpRequest) -> dict[str, Any]:
        quote_form_p1 = QuoteForm(request.POST)
        timestamp = datetime.now()
        if quote_form_p1.is_valid():
            cleaned_data_p1 = quote_form_p1.cleaned_data
            try:
                cleaned_data_p1["note"] = cleaned_data_p1["note"].strip()
            except:
                pass
            try:
                cleaned_data_p1["zipcode"] = cleaned_data_p1["zipcode"].strip().upper()
            except:
                pass
            try:
                cleaned_data_p1["address"] = cleaned_data_p1["address"].strip()
            except:
                pass
            customer = cleaned_data_p1.get("customer_name")
            customer_id = customer.id if customer else 999
            id_prefix = f"QT{timestamp.strftime('%Y%m%d')}{''.join(random.choices(string.ascii_uppercase, k=2))}{customer_id}"
            parent_id = f"{id_prefix}{timestamp.strftime('%H%M')}"
            quote_formset = formset_factory(QuoteForm, extra=1)
            quote_form = quote_formset(request.POST)
            q_valid = all([q.is_valid() for q in quote_form])
            if q_valid:
                cleaned_data_p2 = [q.cleaned_data for q in quote_form]
                i = 1
                quote_data = []
                for d in cleaned_data_p2:
                    data = {}
                    quote_id = f"{parent_id}{''.join(random.choices(string.ascii_uppercase, k=2))}{i}"
                    data.update(cleaned_data_p1)
                    data["created_at"] = timestamp.date()
                    data["parent_id"] = parent_id
                    data["quote_id"] = quote_id
                    data["warehouse"] = d["warehouse"]
                    data["load_type"] = d["load_type"]
                    data["is_lift_gate"] = d["is_lift_gate"]
                    data["cost"] = d["cost"]
                    data["price"] = d["price"]
                    data["distance_mile"] = d["distance_mile"]
                    try:
                        data["comment"] = d["comment"].strip()
                    except:
                        data["comment"] = d["comment"]
                    quote_data.append(data)
                    i += 1
                quote_instances = [Quote(**d) for d in quote_data]
                all_quotes = bulk_create_with_history(quote_instances, Quote)
            else:
                raise RuntimeError(f"invalid 报价!")
        else:
            raise RuntimeError(f"invalid 询价信息!")
        context = {}
        context["parent_id"] = parent_id
        context["all_quotes"] = all_quotes
        context["step"] = "review"
        return context

    def handle_quote_search_post(self, request: HttpRequest) -> dict[str, Any]:
        start_date = request.POST.get("start_date", None)
        end_date = request.POST.get("end_date", None)
        if start_date and end_date:
            criteria = models.Q(created_at__gte=start_date) & models.Q(
                created_at__lte=end_date
            )
        elif start_date:
            criteria = models.Q(created_at__gte=start_date)
        elif end_date:
            criteria = models.Q(created_at__lte=end_date)
        else:
            default_date = datetime.now().date() + timedelta(days=-30)
            criteria = models.Q(created_at__gte=default_date)
        quote = Quote.objects.select_related("warehouse", "customer_name").filter(
            criteria
        )
        context = {"start_date": start_date, "end_date": end_date, "quote": quote}
        return context

    def handle_single_excel_export(self, request: HttpRequest) -> HttpResponse:
        parent_id = request.POST.get("parent_id")
        quote = (
            Quote.objects.select_related("warehouse", "customer_name")
            .filter(parent_id=parent_id)
            .values(
                "quote_id",
                "customer_name__full_name",
                "created_at",
                "warehouse__name",
                "zipcode",
                "address",
                "load_type",
                "is_lift_gate",
                "price",
            )
            .order_by("-price")
        )
        data = [q for q in quote]
        df = pd.DataFrame.from_records(data)
        df = df.rename(
            {
                "quote_id": "询盘号",
                "customer_name__full_name": "客户",
                "created_at": "询盘日期",
                "warehouse__name": "发货仓库",
                "zipcode": "目的地",
                "address": "详细地址",
                "load_type": "FTL/LTL",
                "is_lift_gate": "是否带尾板",
                "price": "报价($)",
            },
            axis=1,
        )
        response = HttpResponse(
            content_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        )
        response["Content-Disposition"] = f"attachment; filename={parent_id}.xlsx"
        df.to_excel(excel_writer=response, index=False, columns=df.columns)
        return response

    def handle_update_post(self, request: HttpRequest) -> dict[str, Any]:
        quote_id = request.POST.get("quote_id")
        quote = Quote.objects.select_related("warehouse", "customer_name").get(
            quote_id=quote_id
        )
        quote_form = QuoteForm(request.POST)
        if quote_form.is_valid():
            data = quote_form.cleaned_data
            for k, v in data.items():
                if v:
                    setattr(quote, k, v)
            quote.save()
        else:
            raise ValueError(f"invalid quote data: {quote_form}")
        context = self.handle_history_quote_get(request)
        mutable_post = request.POST.copy()
        mutable_post.update(context)
        request.POST = mutable_post
        return self.handle_quote_search_post(request)

    def handle_quote_detail_get(self, request: HttpRequest) -> dict[str, Any]:
        quote_id = request.GET.get("qid")
        context = {}
        try:
            quote = QuotationMaster.objects.get(id=quote_id)
            fee_details = FeeDetail.objects.filter(quotation_id=quote).order_by("fee_type")
            context["quote"] = quote
            context["fee_details"] = fee_details
        except QuotationMaster.DoesNotExist:
            context["error"] = "找不到该报价表"
        return context
