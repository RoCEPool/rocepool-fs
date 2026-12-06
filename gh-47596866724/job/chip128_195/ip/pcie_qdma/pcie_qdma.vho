-- (c) Copyright 1986-2022 Xilinx, Inc. All Rights Reserved.
-- (c) Copyright 2022-2026 Advanced Micro Devices, Inc. All rights reserved.
-- 
-- This file contains confidential and proprietary information
-- of AMD and is protected under U.S. and international copyright
-- and other intellectual property laws.
-- 
-- DISCLAIMER
-- This disclaimer is not a license and does not grant any
-- rights to the materials distributed herewith. Except as
-- otherwise provided in a valid license issued to you by
-- AMD, and to the maximum extent permitted by applicable
-- law: (1) THESE MATERIALS ARE MADE AVAILABLE "AS IS" AND
-- WITH ALL FAULTS, AND AMD HEREBY DISCLAIMS ALL WARRANTIES
-- AND CONDITIONS, EXPRESS, IMPLIED, OR STATUTORY, INCLUDING
-- BUT NOT LIMITED TO WARRANTIES OF MERCHANTABILITY, NON-
-- INFRINGEMENT, OR FITNESS FOR ANY PARTICULAR PURPOSE; and
-- (2) AMD shall not be liable (whether in contract or tort,
-- including negligence, or under any other theory of
-- liability) for any loss or damage of any kind or nature
-- related to, arising under or in connection with these
-- materials, including for any direct, or any indirect,
-- special, incidental, or consequential loss or damage
-- (including loss of data, profits, goodwill, or any type of
-- loss or damage suffered as a result of any action brought
-- by a third party) even if such damage or loss was
-- reasonably foreseeable or AMD had been advised of the
-- possibility of the same.
-- 
-- CRITICAL APPLICATIONS
-- AMD products are not designed or intended to be fail-
-- safe, or for use in any application requiring fail-safe
-- performance, such as life-support or safety devices or
-- systems, Class III medical devices, nuclear facilities,
-- applications related to the deployment of airbags, or any
-- other applications that could lead to death, personal
-- injury, or severe property or environmental damage
-- (individually and collectively, "Critical
-- Applications"). Customer assumes the sole risk and
-- liability of any use of AMD products in Critical
-- Applications, subject only to applicable laws and
-- regulations governing limitations on product liability.
-- 
-- THIS COPYRIGHT NOTICE AND DISCLAIMER MUST BE RETAINED AS
-- PART OF THIS FILE AT ALL TIMES.
-- 
-- DO NOT MODIFY THIS FILE.
-- IP VLNV: xilinx.com:ip:qdma:5.1
-- IP Revision: 2

-- The following code must appear in the VHDL architecture header.

------------- Begin Cut here for COMPONENT Declaration ------ COMP_TAG
COMPONENT pcie_qdma
  PORT (
    sys_clk : IN STD_LOGIC;
    sys_clk_gt : IN STD_LOGIC;
    sys_rst_n : IN STD_LOGIC;
    user_lnk_up : OUT STD_LOGIC;
    pci_exp_txp : OUT STD_LOGIC_VECTOR(15 DOWNTO 0);
    pci_exp_txn : OUT STD_LOGIC_VECTOR(15 DOWNTO 0);
    pci_exp_rxp : IN STD_LOGIC_VECTOR(15 DOWNTO 0);
    pci_exp_rxn : IN STD_LOGIC_VECTOR(15 DOWNTO 0);
    axi_aclk : OUT STD_LOGIC;
    axi_aresetn : OUT STD_LOGIC;
    usr_irq_in_vld : IN STD_LOGIC;
    usr_irq_in_vec : IN STD_LOGIC_VECTOR(10 DOWNTO 0);
    usr_irq_in_fnc : IN STD_LOGIC_VECTOR(7 DOWNTO 0);
    usr_irq_out_ack : OUT STD_LOGIC;
    usr_irq_out_fail : OUT STD_LOGIC;
    st_rx_msg_rdy : IN STD_LOGIC;
    st_rx_msg_valid : OUT STD_LOGIC;
    st_rx_msg_last : OUT STD_LOGIC;
    st_rx_msg_data : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    tm_dsc_sts_vld : OUT STD_LOGIC;
    tm_dsc_sts_port_id : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    tm_dsc_sts_qen : OUT STD_LOGIC;
    tm_dsc_sts_byp : OUT STD_LOGIC;
    tm_dsc_sts_dir : OUT STD_LOGIC;
    tm_dsc_sts_mm : OUT STD_LOGIC;
    tm_dsc_sts_error : OUT STD_LOGIC;
    tm_dsc_sts_qid : OUT STD_LOGIC_VECTOR(10 DOWNTO 0);
    tm_dsc_sts_avl : OUT STD_LOGIC_VECTOR(15 DOWNTO 0);
    tm_dsc_sts_qinv : OUT STD_LOGIC;
    tm_dsc_sts_irq_arm : OUT STD_LOGIC;
    tm_dsc_sts_rdy : IN STD_LOGIC;
    tm_dsc_sts_pidx : OUT STD_LOGIC_VECTOR(15 DOWNTO 0);
    dsc_crdt_in_crdt : IN STD_LOGIC_VECTOR(15 DOWNTO 0);
    dsc_crdt_in_qid : IN STD_LOGIC_VECTOR(10 DOWNTO 0);
    dsc_crdt_in_dir : IN STD_LOGIC;
    dsc_crdt_in_fence : IN STD_LOGIC;
    dsc_crdt_in_vld : IN STD_LOGIC;
    dsc_crdt_in_rdy : OUT STD_LOGIC;
    m_axi_awready : IN STD_LOGIC;
    m_axi_wready : IN STD_LOGIC;
    m_axi_bid : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_bresp : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axi_bvalid : IN STD_LOGIC;
    m_axi_arready : IN STD_LOGIC;
    m_axi_rid : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_rdata : IN STD_LOGIC_VECTOR(511 DOWNTO 0);
    m_axi_rresp : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axi_rlast : IN STD_LOGIC;
    m_axi_rvalid : IN STD_LOGIC;
    m_axi_awid : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_awaddr : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    m_axi_awuser : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axi_awlen : OUT STD_LOGIC_VECTOR(7 DOWNTO 0);
    m_axi_awsize : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axi_awburst : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axi_awprot : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axi_awvalid : OUT STD_LOGIC;
    m_axi_awlock : OUT STD_LOGIC;
    m_axi_awcache : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_wdata : OUT STD_LOGIC_VECTOR(511 DOWNTO 0);
    m_axi_wuser : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    m_axi_wstrb : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    m_axi_wlast : OUT STD_LOGIC;
    m_axi_wvalid : OUT STD_LOGIC;
    m_axi_bready : OUT STD_LOGIC;
    m_axi_arid : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_araddr : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    m_axi_aruser : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axi_arlen : OUT STD_LOGIC_VECTOR(7 DOWNTO 0);
    m_axi_arsize : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axi_arburst : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axi_arprot : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axi_arvalid : OUT STD_LOGIC;
    m_axi_arlock : OUT STD_LOGIC;
    m_axi_arcache : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axi_rready : OUT STD_LOGIC;
    m_axil_awaddr : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axil_awuser : OUT STD_LOGIC_VECTOR(54 DOWNTO 0);
    m_axil_awprot : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axil_awvalid : OUT STD_LOGIC;
    m_axil_awready : IN STD_LOGIC;
    m_axil_wdata : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axil_wstrb : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    m_axil_wvalid : OUT STD_LOGIC;
    m_axil_wready : IN STD_LOGIC;
    m_axil_bvalid : IN STD_LOGIC;
    m_axil_bresp : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axil_bready : OUT STD_LOGIC;
    m_axil_araddr : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axil_aruser : OUT STD_LOGIC_VECTOR(54 DOWNTO 0);
    m_axil_arprot : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    m_axil_arvalid : OUT STD_LOGIC;
    m_axil_arready : IN STD_LOGIC;
    m_axil_rdata : IN STD_LOGIC_VECTOR(31 DOWNTO 0);
    m_axil_rresp : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    m_axil_rvalid : IN STD_LOGIC;
    m_axil_rready : OUT STD_LOGIC;
    csr_prog_done : OUT STD_LOGIC;
    s_axil_csr_awaddr : IN STD_LOGIC_VECTOR(31 DOWNTO 0);
    s_axil_csr_awprot : IN STD_LOGIC_VECTOR(2 DOWNTO 0);
    s_axil_csr_awvalid : IN STD_LOGIC;
    s_axil_csr_awready : OUT STD_LOGIC;
    s_axil_csr_wdata : IN STD_LOGIC_VECTOR(31 DOWNTO 0);
    s_axil_csr_wstrb : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axil_csr_wvalid : IN STD_LOGIC;
    s_axil_csr_wready : OUT STD_LOGIC;
    s_axil_csr_bvalid : OUT STD_LOGIC;
    s_axil_csr_bresp : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axil_csr_bready : IN STD_LOGIC;
    s_axil_csr_araddr : IN STD_LOGIC_VECTOR(31 DOWNTO 0);
    s_axil_csr_arprot : IN STD_LOGIC_VECTOR(2 DOWNTO 0);
    s_axil_csr_arvalid : IN STD_LOGIC;
    s_axil_csr_arready : OUT STD_LOGIC;
    s_axil_csr_rdata : OUT STD_LOGIC_VECTOR(31 DOWNTO 0);
    s_axil_csr_rresp : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axil_csr_rvalid : OUT STD_LOGIC;
    s_axil_csr_rready : IN STD_LOGIC;
    s_axib_awid : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_awaddr : IN STD_LOGIC_VECTOR(63 DOWNTO 0);
    s_axib_awregion : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_awlen : IN STD_LOGIC_VECTOR(7 DOWNTO 0);
    s_axib_awsize : IN STD_LOGIC_VECTOR(2 DOWNTO 0);
    s_axib_awburst : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axib_awvalid : IN STD_LOGIC;
    s_axib_wdata : IN STD_LOGIC_VECTOR(511 DOWNTO 0);
    s_axib_wstrb : IN STD_LOGIC_VECTOR(63 DOWNTO 0);
    s_axib_wlast : IN STD_LOGIC;
    s_axib_wvalid : IN STD_LOGIC;
    s_axib_wuser : IN STD_LOGIC_VECTOR(63 DOWNTO 0);
    s_axib_ruser : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    s_axib_bready : IN STD_LOGIC;
    s_axib_arid : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_araddr : IN STD_LOGIC_VECTOR(63 DOWNTO 0);
    s_axib_aruser : IN STD_LOGIC_VECTOR(11 DOWNTO 0);
    s_axib_awuser : IN STD_LOGIC_VECTOR(11 DOWNTO 0);
    s_axib_arregion : IN STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_arlen : IN STD_LOGIC_VECTOR(7 DOWNTO 0);
    s_axib_arsize : IN STD_LOGIC_VECTOR(2 DOWNTO 0);
    s_axib_arburst : IN STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axib_arvalid : IN STD_LOGIC;
    s_axib_rready : IN STD_LOGIC;
    s_axib_awready : OUT STD_LOGIC;
    s_axib_wready : OUT STD_LOGIC;
    s_axib_bid : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_bresp : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axib_bvalid : OUT STD_LOGIC;
    s_axib_arready : OUT STD_LOGIC;
    s_axib_rid : OUT STD_LOGIC_VECTOR(3 DOWNTO 0);
    s_axib_rdata : OUT STD_LOGIC_VECTOR(511 DOWNTO 0);
    s_axib_rresp : OUT STD_LOGIC_VECTOR(1 DOWNTO 0);
    s_axib_rlast : OUT STD_LOGIC;
    s_axib_rvalid : OUT STD_LOGIC;
    soft_reset_n : IN STD_LOGIC;
    phy_ready : OUT STD_LOGIC;
    qsts_out_op : OUT STD_LOGIC_VECTOR(7 DOWNTO 0);
    qsts_out_data : OUT STD_LOGIC_VECTOR(63 DOWNTO 0);
    qsts_out_port_id : OUT STD_LOGIC_VECTOR(2 DOWNTO 0);
    qsts_out_qid : OUT STD_LOGIC_VECTOR(12 DOWNTO 0);
    qsts_out_vld : OUT STD_LOGIC;
    qsts_out_rdy : IN STD_LOGIC 
  );
END COMPONENT;
-- COMP_TAG_END ------ End COMPONENT Declaration ------------

-- The following code must appear in the VHDL architecture
-- body. Substitute your own instance name and net names.

------------- Begin Cut here for INSTANTIATION Template ----- INST_TAG
your_instance_name : pcie_qdma
  PORT MAP (
    sys_clk => sys_clk,
    sys_clk_gt => sys_clk_gt,
    sys_rst_n => sys_rst_n,
    user_lnk_up => user_lnk_up,
    pci_exp_txp => pci_exp_txp,
    pci_exp_txn => pci_exp_txn,
    pci_exp_rxp => pci_exp_rxp,
    pci_exp_rxn => pci_exp_rxn,
    axi_aclk => axi_aclk,
    axi_aresetn => axi_aresetn,
    usr_irq_in_vld => usr_irq_in_vld,
    usr_irq_in_vec => usr_irq_in_vec,
    usr_irq_in_fnc => usr_irq_in_fnc,
    usr_irq_out_ack => usr_irq_out_ack,
    usr_irq_out_fail => usr_irq_out_fail,
    st_rx_msg_rdy => st_rx_msg_rdy,
    st_rx_msg_valid => st_rx_msg_valid,
    st_rx_msg_last => st_rx_msg_last,
    st_rx_msg_data => st_rx_msg_data,
    tm_dsc_sts_vld => tm_dsc_sts_vld,
    tm_dsc_sts_port_id => tm_dsc_sts_port_id,
    tm_dsc_sts_qen => tm_dsc_sts_qen,
    tm_dsc_sts_byp => tm_dsc_sts_byp,
    tm_dsc_sts_dir => tm_dsc_sts_dir,
    tm_dsc_sts_mm => tm_dsc_sts_mm,
    tm_dsc_sts_error => tm_dsc_sts_error,
    tm_dsc_sts_qid => tm_dsc_sts_qid,
    tm_dsc_sts_avl => tm_dsc_sts_avl,
    tm_dsc_sts_qinv => tm_dsc_sts_qinv,
    tm_dsc_sts_irq_arm => tm_dsc_sts_irq_arm,
    tm_dsc_sts_rdy => tm_dsc_sts_rdy,
    tm_dsc_sts_pidx => tm_dsc_sts_pidx,
    dsc_crdt_in_crdt => dsc_crdt_in_crdt,
    dsc_crdt_in_qid => dsc_crdt_in_qid,
    dsc_crdt_in_dir => dsc_crdt_in_dir,
    dsc_crdt_in_fence => dsc_crdt_in_fence,
    dsc_crdt_in_vld => dsc_crdt_in_vld,
    dsc_crdt_in_rdy => dsc_crdt_in_rdy,
    m_axi_awready => m_axi_awready,
    m_axi_wready => m_axi_wready,
    m_axi_bid => m_axi_bid,
    m_axi_bresp => m_axi_bresp,
    m_axi_bvalid => m_axi_bvalid,
    m_axi_arready => m_axi_arready,
    m_axi_rid => m_axi_rid,
    m_axi_rdata => m_axi_rdata,
    m_axi_rresp => m_axi_rresp,
    m_axi_rlast => m_axi_rlast,
    m_axi_rvalid => m_axi_rvalid,
    m_axi_awid => m_axi_awid,
    m_axi_awaddr => m_axi_awaddr,
    m_axi_awuser => m_axi_awuser,
    m_axi_awlen => m_axi_awlen,
    m_axi_awsize => m_axi_awsize,
    m_axi_awburst => m_axi_awburst,
    m_axi_awprot => m_axi_awprot,
    m_axi_awvalid => m_axi_awvalid,
    m_axi_awlock => m_axi_awlock,
    m_axi_awcache => m_axi_awcache,
    m_axi_wdata => m_axi_wdata,
    m_axi_wuser => m_axi_wuser,
    m_axi_wstrb => m_axi_wstrb,
    m_axi_wlast => m_axi_wlast,
    m_axi_wvalid => m_axi_wvalid,
    m_axi_bready => m_axi_bready,
    m_axi_arid => m_axi_arid,
    m_axi_araddr => m_axi_araddr,
    m_axi_aruser => m_axi_aruser,
    m_axi_arlen => m_axi_arlen,
    m_axi_arsize => m_axi_arsize,
    m_axi_arburst => m_axi_arburst,
    m_axi_arprot => m_axi_arprot,
    m_axi_arvalid => m_axi_arvalid,
    m_axi_arlock => m_axi_arlock,
    m_axi_arcache => m_axi_arcache,
    m_axi_rready => m_axi_rready,
    m_axil_awaddr => m_axil_awaddr,
    m_axil_awuser => m_axil_awuser,
    m_axil_awprot => m_axil_awprot,
    m_axil_awvalid => m_axil_awvalid,
    m_axil_awready => m_axil_awready,
    m_axil_wdata => m_axil_wdata,
    m_axil_wstrb => m_axil_wstrb,
    m_axil_wvalid => m_axil_wvalid,
    m_axil_wready => m_axil_wready,
    m_axil_bvalid => m_axil_bvalid,
    m_axil_bresp => m_axil_bresp,
    m_axil_bready => m_axil_bready,
    m_axil_araddr => m_axil_araddr,
    m_axil_aruser => m_axil_aruser,
    m_axil_arprot => m_axil_arprot,
    m_axil_arvalid => m_axil_arvalid,
    m_axil_arready => m_axil_arready,
    m_axil_rdata => m_axil_rdata,
    m_axil_rresp => m_axil_rresp,
    m_axil_rvalid => m_axil_rvalid,
    m_axil_rready => m_axil_rready,
    csr_prog_done => csr_prog_done,
    s_axil_csr_awaddr => s_axil_csr_awaddr,
    s_axil_csr_awprot => s_axil_csr_awprot,
    s_axil_csr_awvalid => s_axil_csr_awvalid,
    s_axil_csr_awready => s_axil_csr_awready,
    s_axil_csr_wdata => s_axil_csr_wdata,
    s_axil_csr_wstrb => s_axil_csr_wstrb,
    s_axil_csr_wvalid => s_axil_csr_wvalid,
    s_axil_csr_wready => s_axil_csr_wready,
    s_axil_csr_bvalid => s_axil_csr_bvalid,
    s_axil_csr_bresp => s_axil_csr_bresp,
    s_axil_csr_bready => s_axil_csr_bready,
    s_axil_csr_araddr => s_axil_csr_araddr,
    s_axil_csr_arprot => s_axil_csr_arprot,
    s_axil_csr_arvalid => s_axil_csr_arvalid,
    s_axil_csr_arready => s_axil_csr_arready,
    s_axil_csr_rdata => s_axil_csr_rdata,
    s_axil_csr_rresp => s_axil_csr_rresp,
    s_axil_csr_rvalid => s_axil_csr_rvalid,
    s_axil_csr_rready => s_axil_csr_rready,
    s_axib_awid => s_axib_awid,
    s_axib_awaddr => s_axib_awaddr,
    s_axib_awregion => s_axib_awregion,
    s_axib_awlen => s_axib_awlen,
    s_axib_awsize => s_axib_awsize,
    s_axib_awburst => s_axib_awburst,
    s_axib_awvalid => s_axib_awvalid,
    s_axib_wdata => s_axib_wdata,
    s_axib_wstrb => s_axib_wstrb,
    s_axib_wlast => s_axib_wlast,
    s_axib_wvalid => s_axib_wvalid,
    s_axib_wuser => s_axib_wuser,
    s_axib_ruser => s_axib_ruser,
    s_axib_bready => s_axib_bready,
    s_axib_arid => s_axib_arid,
    s_axib_araddr => s_axib_araddr,
    s_axib_aruser => s_axib_aruser,
    s_axib_awuser => s_axib_awuser,
    s_axib_arregion => s_axib_arregion,
    s_axib_arlen => s_axib_arlen,
    s_axib_arsize => s_axib_arsize,
    s_axib_arburst => s_axib_arburst,
    s_axib_arvalid => s_axib_arvalid,
    s_axib_rready => s_axib_rready,
    s_axib_awready => s_axib_awready,
    s_axib_wready => s_axib_wready,
    s_axib_bid => s_axib_bid,
    s_axib_bresp => s_axib_bresp,
    s_axib_bvalid => s_axib_bvalid,
    s_axib_arready => s_axib_arready,
    s_axib_rid => s_axib_rid,
    s_axib_rdata => s_axib_rdata,
    s_axib_rresp => s_axib_rresp,
    s_axib_rlast => s_axib_rlast,
    s_axib_rvalid => s_axib_rvalid,
    soft_reset_n => soft_reset_n,
    phy_ready => phy_ready,
    qsts_out_op => qsts_out_op,
    qsts_out_data => qsts_out_data,
    qsts_out_port_id => qsts_out_port_id,
    qsts_out_qid => qsts_out_qid,
    qsts_out_vld => qsts_out_vld,
    qsts_out_rdy => qsts_out_rdy
  );
-- INST_TAG_END ------ End INSTANTIATION Template ---------

-- You must compile the wrapper file pcie_qdma.vhd when simulating
-- the core, pcie_qdma. When compiling the wrapper file, be sure to
-- reference the VHDL simulation library.



