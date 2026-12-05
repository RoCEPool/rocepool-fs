// Copyright 1986-2022 Xilinx, Inc. All Rights Reserved.
// Copyright 2022-2026 Advanced Micro Devices, Inc. All Rights Reserved.
// -------------------------------------------------------------------------------
// This file contains confidential and proprietary information
// of AMD and is protected under U.S. and international copyright
// and other intellectual property laws.
//
// DISCLAIMER
// This disclaimer is not a license and does not grant any
// rights to the materials distributed herewith. Except as
// otherwise provided in a valid license issued to you by
// AMD, and to the maximum extent permitted by applicable
// law: (1) THESE MATERIALS ARE MADE AVAILABLE "AS IS" AND
// WITH ALL FAULTS, AND AMD HEREBY DISCLAIMS ALL WARRANTIES
// AND CONDITIONS, EXPRESS, IMPLIED, OR STATUTORY, INCLUDING
// BUT NOT LIMITED TO WARRANTIES OF MERCHANTABILITY, NON-
// INFRINGEMENT, OR FITNESS FOR ANY PARTICULAR PURPOSE; and
// (2) AMD shall not be liable (whether in contract or tort,
// including negligence, or under any other theory of
// liability) for any loss or damage of any kind or nature
// related to, arising under or in connection with these
// materials, including for any direct, or any indirect,
// special, incidental, or consequential loss or damage
// (including loss of data, profits, goodwill, or any type of
// loss or damage suffered as a result of any action brought
// by a third party) even if such damage or loss was
// reasonably foreseeable or AMD had been advised of the
// possibility of the same.
//
// CRITICAL APPLICATIONS
// AMD products are not designed or intended to be fail-
// safe, or for use in any application requiring fail-safe
// performance, such as life-support or safety devices or
// systems, Class III medical devices, nuclear facilities,
// applications related to the deployment of airbags, or any
// other applications that could lead to death, personal
// injury, or severe property or environmental damage
// (individually and collectively, "Critical
// Applications"). Customer assumes the sole risk and
// liability of any use of AMD products in Critical
// Applications, subject only to applicable laws and
// regulations governing limitations on product liability.
//
// THIS COPYRIGHT NOTICE AND DISCLAIMER MUST BE RETAINED AS
// PART OF THIS FILE AT ALL TIMES.
//
// DO NOT MODIFY THIS FILE.

// MODULE VLNV: xilinx.com:ip:qdma:5.1

`timescale 1ps / 1ps

`include "vivado_interfaces.svh"

module pcie_qdma_sv (
  (* X_INTERFACE_INFO = "xilinx.com:interface:aximm:1.0 M_AXI" *)
  (* X_INTERFACE_MODE = "master M_AXI" *)
  (* X_INTERFACE_PARAMETER = "XIL_INTERFACENAME M_AXI, FREQ_HZ 250000000, NUM_READ_OUTSTANDING 32, NUM_WRITE_OUTSTANDING 32, NUM_READ_THREADS 1, NUM_WRITE_THREADS 1, SUPPORTS_NARROW_BURST 0, HAS_BURST 0, HAS_BURST.VALUE_SRC CONSTANT, DATA_WIDTH 512, PROTOCOL AXI4, ID_WIDTH 4, ADDR_WIDTH 64, AWUSER_WIDTH 32, ARUSER_WIDTH 32, WUSER_WIDTH 64, RUSER_WIDTH 0, BUSER_WIDTH 0, READ_WRITE_MODE READ_WRITE, HAS_LOCK 1, HAS_PROT 1, HAS_CACHE 1, HAS_QOS 0, HAS_REGION 0, HAS_WSTRB 1, HAS_BRESP 1, HAS_RRESP 1, MAX_BURST_LENGTH 256, PHASE 0.0, RUSER_BITS_PER_BYTE 0, WUSER_BITS_PER_BYTE 0, INSERT_VIP 0" *)
  vivado_aximm_v1_0.master M_AXI,
  (* X_INTERFACE_INFO = "xilinx.com:interface:aximm:1.0 S_AXI_BRIDGE" *)
  (* X_INTERFACE_MODE = "slave S_AXI_BRIDGE" *)
  (* X_INTERFACE_PARAMETER = "XIL_INTERFACENAME S_AXI_BRIDGE, FREQ_HZ 250000000, NUM_READ_OUTSTANDING 8, NUM_WRITE_OUTSTANDING 8, SUPPORTS_NARROW_BURST 0, DATA_WIDTH 512, PROTOCOL AXI4, ID_WIDTH 4, ADDR_WIDTH 64, AWUSER_WIDTH 12, ARUSER_WIDTH 12, WUSER_WIDTH 64, RUSER_WIDTH 64, BUSER_WIDTH 0, READ_WRITE_MODE READ_WRITE, HAS_BURST 1, HAS_LOCK 0, HAS_PROT 0, HAS_CACHE 0, HAS_QOS 0, HAS_REGION 1, HAS_WSTRB 1, HAS_BRESP 1, HAS_RRESP 1, MAX_BURST_LENGTH 256, PHASE 0.0, NUM_READ_THREADS 1, NUM_WRITE_THREADS 1, RUSER_BITS_PER_BYTE 0, WUSER_BITS_PER_BYTE 0, INSERT_VIP 0" *)
  vivado_aximm_v1_0.slave S_AXI_BRIDGE,
  (* X_INTERFACE_INFO = "xilinx.com:interface:aximm:1.0 M_AXI_LITE" *)
  (* X_INTERFACE_MODE = "master M_AXI_LITE" *)
  (* X_INTERFACE_PARAMETER = "XIL_INTERFACENAME M_AXI_LITE, FREQ_HZ 250000000, SUPPORTS_NARROW_BURST 0, DATA_WIDTH 32, PROTOCOL AXI4LITE, ID_WIDTH 0, ADDR_WIDTH 32, AWUSER_WIDTH 55, ARUSER_WIDTH 55, WUSER_WIDTH 0, RUSER_WIDTH 0, BUSER_WIDTH 0, READ_WRITE_MODE READ_WRITE, HAS_BURST 0, HAS_LOCK 0, HAS_PROT 1, HAS_CACHE 0, HAS_QOS 0, HAS_REGION 0, HAS_WSTRB 1, HAS_BRESP 1, HAS_RRESP 1, NUM_READ_OUTSTANDING 1, NUM_WRITE_OUTSTANDING 1, MAX_BURST_LENGTH 1, PHASE 0.0, NUM_READ_THREADS 1, NUM_WRITE_THREADS 1, RUSER_BITS_PER_BYTE 0, WUSER_BITS_PER_BYTE 0, INSERT_VIP 0" *)
  vivado_axi4_lite_v1_0.master M_AXI_LITE,
  (* X_INTERFACE_INFO = "xilinx.com:interface:aximm:1.0 S_AXI_LITE_CSR" *)
  (* X_INTERFACE_MODE = "slave S_AXI_LITE_CSR" *)
  (* X_INTERFACE_PARAMETER = "XIL_INTERFACENAME S_AXI_LITE_CSR, FREQ_HZ 250000000, SUPPORTS_NARROW_BURST 0, DATA_WIDTH 32, PROTOCOL AXI4LITE, ID_WIDTH 0, ADDR_WIDTH 32, AWUSER_WIDTH 0, ARUSER_WIDTH 0, WUSER_WIDTH 0, RUSER_WIDTH 0, BUSER_WIDTH 0, READ_WRITE_MODE READ_WRITE, HAS_BURST 0, HAS_LOCK 0, HAS_PROT 1, HAS_CACHE 0, HAS_QOS 0, HAS_REGION 0, HAS_WSTRB 1, HAS_BRESP 1, HAS_RRESP 1, NUM_READ_OUTSTANDING 1, NUM_WRITE_OUTSTANDING 1, MAX_BURST_LENGTH 1, PHASE 0.0, NUM_READ_THREADS 1, NUM_WRITE_THREADS 1, RUSER_BITS_PER_BYTE 0, WUSER_BITS_PER_BYTE 0, INSERT_VIP 0" *)
  vivado_axi4_lite_v1_0.slave S_AXI_LITE_CSR,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire sys_clk,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire sys_clk_gt,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire sys_rst_n,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire user_lnk_up,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [15:0] pci_exp_txp,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [15:0] pci_exp_txn,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [15:0] pci_exp_rxp,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [15:0] pci_exp_rxn,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire axi_aclk,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire axi_aresetn,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire usr_irq_in_vld,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [10:0] usr_irq_in_vec,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [7:0] usr_irq_in_fnc,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire usr_irq_out_ack,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire usr_irq_out_fail,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire st_rx_msg_rdy,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire st_rx_msg_valid,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire st_rx_msg_last,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [31:0] st_rx_msg_data,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_vld,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [2:0] tm_dsc_sts_port_id,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_qen,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_byp,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_dir,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_mm,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_error,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [10:0] tm_dsc_sts_qid,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [15:0] tm_dsc_sts_avl,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_qinv,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire tm_dsc_sts_irq_arm,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire tm_dsc_sts_rdy,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [15:0] tm_dsc_sts_pidx,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [15:0] dsc_crdt_in_crdt,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire [10:0] dsc_crdt_in_qid,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire dsc_crdt_in_dir,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire dsc_crdt_in_fence,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire dsc_crdt_in_vld,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire dsc_crdt_in_rdy,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [54:0] m_axil_awuser,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [54:0] m_axil_aruser,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire csr_prog_done,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire soft_reset_n,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire phy_ready,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [7:0] qsts_out_op,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [63:0] qsts_out_data,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [2:0] qsts_out_port_id,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire [12:0] qsts_out_qid,
  (* X_INTERFACE_IGNORE = "true" *)
  output wire qsts_out_vld,
  (* X_INTERFACE_IGNORE = "true" *)
  input wire qsts_out_rdy
);

  // interface wire assignments
  assign M_AXI.ARQOS = 0;
  assign M_AXI.ARREGION = 0;
  assign M_AXI.AWQOS = 0;
  assign M_AXI.AWREGION = 0;
  assign M_AXI.WID = 0;
  assign S_AXI_BRIDGE.BUSER = 0;

  pcie_qdma inst (
    .sys_clk(sys_clk),
    .sys_clk_gt(sys_clk_gt),
    .sys_rst_n(sys_rst_n),
    .user_lnk_up(user_lnk_up),
    .pci_exp_txp(pci_exp_txp),
    .pci_exp_txn(pci_exp_txn),
    .pci_exp_rxp(pci_exp_rxp),
    .pci_exp_rxn(pci_exp_rxn),
    .axi_aclk(axi_aclk),
    .axi_aresetn(axi_aresetn),
    .usr_irq_in_vld(usr_irq_in_vld),
    .usr_irq_in_vec(usr_irq_in_vec),
    .usr_irq_in_fnc(usr_irq_in_fnc),
    .usr_irq_out_ack(usr_irq_out_ack),
    .usr_irq_out_fail(usr_irq_out_fail),
    .st_rx_msg_rdy(st_rx_msg_rdy),
    .st_rx_msg_valid(st_rx_msg_valid),
    .st_rx_msg_last(st_rx_msg_last),
    .st_rx_msg_data(st_rx_msg_data),
    .tm_dsc_sts_vld(tm_dsc_sts_vld),
    .tm_dsc_sts_port_id(tm_dsc_sts_port_id),
    .tm_dsc_sts_qen(tm_dsc_sts_qen),
    .tm_dsc_sts_byp(tm_dsc_sts_byp),
    .tm_dsc_sts_dir(tm_dsc_sts_dir),
    .tm_dsc_sts_mm(tm_dsc_sts_mm),
    .tm_dsc_sts_error(tm_dsc_sts_error),
    .tm_dsc_sts_qid(tm_dsc_sts_qid),
    .tm_dsc_sts_avl(tm_dsc_sts_avl),
    .tm_dsc_sts_qinv(tm_dsc_sts_qinv),
    .tm_dsc_sts_irq_arm(tm_dsc_sts_irq_arm),
    .tm_dsc_sts_rdy(tm_dsc_sts_rdy),
    .tm_dsc_sts_pidx(tm_dsc_sts_pidx),
    .dsc_crdt_in_crdt(dsc_crdt_in_crdt),
    .dsc_crdt_in_qid(dsc_crdt_in_qid),
    .dsc_crdt_in_dir(dsc_crdt_in_dir),
    .dsc_crdt_in_fence(dsc_crdt_in_fence),
    .dsc_crdt_in_vld(dsc_crdt_in_vld),
    .dsc_crdt_in_rdy(dsc_crdt_in_rdy),
    .m_axi_awready(M_AXI.AWREADY),
    .m_axi_wready(M_AXI.WREADY),
    .m_axi_bid(M_AXI.BID),
    .m_axi_bresp(M_AXI.BRESP),
    .m_axi_bvalid(M_AXI.BVALID),
    .m_axi_arready(M_AXI.ARREADY),
    .m_axi_rid(M_AXI.RID),
    .m_axi_rdata(M_AXI.RDATA),
    .m_axi_rresp(M_AXI.RRESP),
    .m_axi_rlast(M_AXI.RLAST),
    .m_axi_rvalid(M_AXI.RVALID),
    .m_axi_awid(M_AXI.AWID),
    .m_axi_awaddr(M_AXI.AWADDR),
    .m_axi_awuser(M_AXI.AWUSER),
    .m_axi_awlen(M_AXI.AWLEN),
    .m_axi_awsize(M_AXI.AWSIZE),
    .m_axi_awburst(M_AXI.AWBURST),
    .m_axi_awprot(M_AXI.AWPROT),
    .m_axi_awvalid(M_AXI.AWVALID),
    .m_axi_awlock(M_AXI.AWLOCK),
    .m_axi_awcache(M_AXI.AWCACHE),
    .m_axi_wdata(M_AXI.WDATA),
    .m_axi_wuser(M_AXI.WUSER),
    .m_axi_wstrb(M_AXI.WSTRB),
    .m_axi_wlast(M_AXI.WLAST),
    .m_axi_wvalid(M_AXI.WVALID),
    .m_axi_bready(M_AXI.BREADY),
    .m_axi_arid(M_AXI.ARID),
    .m_axi_araddr(M_AXI.ARADDR),
    .m_axi_aruser(M_AXI.ARUSER),
    .m_axi_arlen(M_AXI.ARLEN),
    .m_axi_arsize(M_AXI.ARSIZE),
    .m_axi_arburst(M_AXI.ARBURST),
    .m_axi_arprot(M_AXI.ARPROT),
    .m_axi_arvalid(M_AXI.ARVALID),
    .m_axi_arlock(M_AXI.ARLOCK),
    .m_axi_arcache(M_AXI.ARCACHE),
    .m_axi_rready(M_AXI.RREADY),
    .m_axil_awaddr(M_AXI_LITE.AWADDR),
    .m_axil_awuser(m_axil_awuser),
    .m_axil_awprot(M_AXI_LITE.AWPROT),
    .m_axil_awvalid(M_AXI_LITE.AWVALID),
    .m_axil_awready(M_AXI_LITE.AWREADY),
    .m_axil_wdata(M_AXI_LITE.WDATA),
    .m_axil_wstrb(M_AXI_LITE.WSTRB),
    .m_axil_wvalid(M_AXI_LITE.WVALID),
    .m_axil_wready(M_AXI_LITE.WREADY),
    .m_axil_bvalid(M_AXI_LITE.BVALID),
    .m_axil_bresp(M_AXI_LITE.BRESP),
    .m_axil_bready(M_AXI_LITE.BREADY),
    .m_axil_araddr(M_AXI_LITE.ARADDR),
    .m_axil_aruser(m_axil_aruser),
    .m_axil_arprot(M_AXI_LITE.ARPROT),
    .m_axil_arvalid(M_AXI_LITE.ARVALID),
    .m_axil_arready(M_AXI_LITE.ARREADY),
    .m_axil_rdata(M_AXI_LITE.RDATA),
    .m_axil_rresp(M_AXI_LITE.RRESP),
    .m_axil_rvalid(M_AXI_LITE.RVALID),
    .m_axil_rready(M_AXI_LITE.RREADY),
    .csr_prog_done(csr_prog_done),
    .s_axil_csr_awaddr(S_AXI_LITE_CSR.AWADDR),
    .s_axil_csr_awprot(S_AXI_LITE_CSR.AWPROT),
    .s_axil_csr_awvalid(S_AXI_LITE_CSR.AWVALID),
    .s_axil_csr_awready(S_AXI_LITE_CSR.AWREADY),
    .s_axil_csr_wdata(S_AXI_LITE_CSR.WDATA),
    .s_axil_csr_wstrb(S_AXI_LITE_CSR.WSTRB),
    .s_axil_csr_wvalid(S_AXI_LITE_CSR.WVALID),
    .s_axil_csr_wready(S_AXI_LITE_CSR.WREADY),
    .s_axil_csr_bvalid(S_AXI_LITE_CSR.BVALID),
    .s_axil_csr_bresp(S_AXI_LITE_CSR.BRESP),
    .s_axil_csr_bready(S_AXI_LITE_CSR.BREADY),
    .s_axil_csr_araddr(S_AXI_LITE_CSR.ARADDR),
    .s_axil_csr_arprot(S_AXI_LITE_CSR.ARPROT),
    .s_axil_csr_arvalid(S_AXI_LITE_CSR.ARVALID),
    .s_axil_csr_arready(S_AXI_LITE_CSR.ARREADY),
    .s_axil_csr_rdata(S_AXI_LITE_CSR.RDATA),
    .s_axil_csr_rresp(S_AXI_LITE_CSR.RRESP),
    .s_axil_csr_rvalid(S_AXI_LITE_CSR.RVALID),
    .s_axil_csr_rready(S_AXI_LITE_CSR.RREADY),
    .s_axib_awid(S_AXI_BRIDGE.AWID),
    .s_axib_awaddr(S_AXI_BRIDGE.AWADDR),
    .s_axib_awregion(S_AXI_BRIDGE.AWREGION),
    .s_axib_awlen(S_AXI_BRIDGE.AWLEN),
    .s_axib_awsize(S_AXI_BRIDGE.AWSIZE),
    .s_axib_awburst(S_AXI_BRIDGE.AWBURST),
    .s_axib_awvalid(S_AXI_BRIDGE.AWVALID),
    .s_axib_wdata(S_AXI_BRIDGE.WDATA),
    .s_axib_wstrb(S_AXI_BRIDGE.WSTRB),
    .s_axib_wlast(S_AXI_BRIDGE.WLAST),
    .s_axib_wvalid(S_AXI_BRIDGE.WVALID),
    .s_axib_wuser(S_AXI_BRIDGE.WUSER),
    .s_axib_ruser(S_AXI_BRIDGE.RUSER),
    .s_axib_bready(S_AXI_BRIDGE.BREADY),
    .s_axib_arid(S_AXI_BRIDGE.ARID),
    .s_axib_araddr(S_AXI_BRIDGE.ARADDR),
    .s_axib_aruser(S_AXI_BRIDGE.ARUSER),
    .s_axib_awuser(S_AXI_BRIDGE.AWUSER),
    .s_axib_arregion(S_AXI_BRIDGE.ARREGION),
    .s_axib_arlen(S_AXI_BRIDGE.ARLEN),
    .s_axib_arsize(S_AXI_BRIDGE.ARSIZE),
    .s_axib_arburst(S_AXI_BRIDGE.ARBURST),
    .s_axib_arvalid(S_AXI_BRIDGE.ARVALID),
    .s_axib_rready(S_AXI_BRIDGE.RREADY),
    .s_axib_awready(S_AXI_BRIDGE.AWREADY),
    .s_axib_wready(S_AXI_BRIDGE.WREADY),
    .s_axib_bid(S_AXI_BRIDGE.BID),
    .s_axib_bresp(S_AXI_BRIDGE.BRESP),
    .s_axib_bvalid(S_AXI_BRIDGE.BVALID),
    .s_axib_arready(S_AXI_BRIDGE.ARREADY),
    .s_axib_rid(S_AXI_BRIDGE.RID),
    .s_axib_rdata(S_AXI_BRIDGE.RDATA),
    .s_axib_rresp(S_AXI_BRIDGE.RRESP),
    .s_axib_rlast(S_AXI_BRIDGE.RLAST),
    .s_axib_rvalid(S_AXI_BRIDGE.RVALID),
    .soft_reset_n(soft_reset_n),
    .phy_ready(phy_ready),
    .qsts_out_op(qsts_out_op),
    .qsts_out_data(qsts_out_data),
    .qsts_out_port_id(qsts_out_port_id),
    .qsts_out_qid(qsts_out_qid),
    .qsts_out_vld(qsts_out_vld),
    .qsts_out_rdy(qsts_out_rdy)
  );

endmodule
